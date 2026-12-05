# TaskFlow

TaskFlow is a distributed background job processing system. FastAPI exposes job submission and status retrieval. PostgreSQL stores each job and its outbox event in one transaction. A separate publisher delivers job IDs to RabbitMQ, and async workers execute the jobs and record their results in PostgreSQL.

See [ARCHITECTURE.md](ARCHITECTURE.md) for the full MVP design.

## Run with Docker Compose

With Docker and Docker Compose v2 running:

```sh
docker compose up --build -d --wait
docker compose ps
```

The API runs Alembic migrations at startup, and Compose starts two worker replicas. Open `http://localhost:8000/docs` to try it. The Compose database credentials are local development defaults. Copy `.env.example` to `.env` to override `API_PORT` or `LOG_LEVEL`. Leave `DATABASE_URL` unset to use the bundled PostgreSQL service.

```sh
curl -i http://localhost:8000/jobs \
  -H 'Content-Type: application/json' \
  -d '{"type":"echo","payload":{"message":"hello"}}'
curl -i "http://localhost:8000/jobs/JOB_ID"
```

Replace `JOB_ID` with the returned UUID, or use the URL path from the `Location` header. Submission returns HTTP 202 after commit. Poll GET until the job is `succeeded` or `failed`. The `echo` job accepts a nonempty string of up to 4096 characters and returns `{"message":"hello"}` under `result` for the sample submission. Invalid input returns 422, and retrieval of an unknown UUID returns 404.

`GET /health/live` checks the API process. `GET /health/ready` checks PostgreSQL and access to both migrated tables, returning 503 on database failure. The API can accept jobs while RabbitMQ is down. Compose checks RabbitMQ separately. Application logs are JSON.

Use `docker compose down` to stop the stack. Named volumes retain PostgreSQL and RabbitMQ data.

## Outbox publisher

`docker compose logs -f publisher` shows successful sends and retry delays. For a local Python process, set `DATABASE_URL` and `RABBITMQ_URL`, apply the migrations, then run `python -m taskflow.publisher`.

| Environment variable | Default in Compose | Purpose |
| --- | --- | --- |
| `RABBITMQ_URL` | `amqp://taskflow:taskflow@rabbitmq:5672/` | AMQP endpoint. The bundled broker credentials are development defaults. |
| `JOBS_QUEUE` | `taskflow.jobs` | Durable queue name. |
| `PUBLISHER_POLL_INTERVAL` | `1` | Seconds to wait when no due rows are available. |
| `PUBLISHER_RETRY_MAX` | `30` | Maximum retry delay in seconds. Delays start at one second and double on consecutive failures. |
| `PUBLISHER_BROKER_TIMEOUT` | `5` | Seconds allowed for broker operations in one publish attempt, including connection setup if needed. |

The publisher locks one due row at a time with PostgreSQL `FOR UPDATE SKIP LOCKED`, so concurrent instances can process different rows. It uses mandatory routing and waits for a positive RabbitMQ confirmation before committing `published_at`. On a connection failure, timeout, or rejected publication, the row stays pending and the publisher reconnects on a later attempt.

Messages are persistent and carry a JSON body with `job_id`, the outbox UUID in the AMQP `message_id`, and the event name in the AMQP `type`. Delivery is at least once. If RabbitMQ accepts a message and the confirmation or database commit is lost, the publisher can send that event again with the same message ID.

## Workers

`docker compose logs -f worker` follows all replicas. Use `docker compose up -d --scale worker=4` to change the local replica count. For a local Python process, set the same `DATABASE_URL`, `RABBITMQ_URL`, and `JOBS_QUEUE` as the publisher, apply migrations, then run `python -m taskflow.worker`.

Each worker handles one delivery at a time. An atomic update claims a due, queued job and increments its attempt number. Duplicate deliveries for running, finished, or delayed jobs are acknowledged without executing the handler. The worker commits the outcome before acknowledging its delivery. Timeouts and retryable handler failures return the job to `queued` with a delayed outbox event, or mark it `failed` when the attempt budget is exhausted.

Workers also scan for expired leases. Recovery reschedules abandoned attempts that have budget remaining and fails those that have exhausted it. Completion checks the attempt number and lease so a stale worker cannot overwrite a newer attempt. Execution is at least once across crashes. Handlers that perform external side effects should use the job ID as an idempotency key where the destination supports it.

| Environment variable | Default | Purpose |
| --- | --- | --- |
| `WORKER_TIMEOUT` | `30` | Seconds allowed for an async handler invocation. |
| `WORKER_LEASE_GRACE` | `15` | Extra lease time beyond the timeout to record the outcome. |
| `WORKER_MAX_ATTEMPTS` | `3` | Total execution attempts per job, including the initial attempt. |
| `WORKER_RETRY_DELAY` | `5` | Seconds before retrying a handler failure or timeout. |
| `WORKER_RECOVERY_INTERVAL` | `5` | Seconds between scans for expired execution leases. |

## Run the integration tests

```sh
docker compose run --build --rm test
```

The test service starts PostgreSQL and RabbitMQ as needed. Tests use a temporary PostgreSQL schema and isolated RabbitMQ queues. They cover API rollback, confirmed publication, and broker recovery. End-to-end tests submit jobs through FastAPI, run the publisher and workers against real backing services, and check duplicate delivery, timeout retries, attempt exhaustion, and lease recovery.

To run directly with Python 3.12, an existing PostgreSQL database, and RabbitMQ:

```sh
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-test.txt
export TEST_DATABASE_URL='postgresql+psycopg://user:password@localhost:5432/taskflow_test'
export TEST_RABBITMQ_URL='amqp://user:password@localhost:5672/'
python -m pytest -q
```

The test database role needs permission to create schemas. The test broker user needs permission to create, publish to, consume from, and delete temporary queues. For local API development, install `requirements.txt`, set `DATABASE_URL` to your PostgreSQL URL, and run `alembic upgrade head` followed by `uvicorn taskflow.main:create_app --factory --no-access-log`.
