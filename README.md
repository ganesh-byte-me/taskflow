# TaskFlow

TaskFlow is a distributed background job processing system. FastAPI exposes job submission and status retrieval. PostgreSQL stores each job and its outbox event in one transaction. A separate publisher delivers job IDs to RabbitMQ, and async workers execute the jobs and record their results in PostgreSQL.

See [ARCHITECTURE.md](ARCHITECTURE.md) for the full MVP design.

## Run with Docker Compose

With Docker and Docker Compose v2 running:

```sh
docker compose up --build -d --wait
docker compose ps
```

The API runs Alembic migrations at startup, and Compose starts two worker replicas. Open `http://localhost:8000/docs` to try it. No host Python installation is required for Compose. Copy `.env.example` to `.env` when you need overrides such as `API_PORT` or `LOG_LEVEL`. Leave `DATABASE_URL` unset to use the bundled PostgreSQL service.

```sh
curl -i http://localhost:8000/jobs \
  -H 'Content-Type: application/json' \
  -d '{"type":"echo","payload":{"message":"hello"}}'
curl -i "http://localhost:8000/jobs/JOB_ID"
```

Replace `JOB_ID` with the returned UUID, or use the URL path from the `Location` header. Submission returns HTTP 202 after commit. Poll GET until the job is `succeeded` or `failed`. The `echo` job accepts a nonempty string of up to 4096 characters and returns `{"message":"hello"}` under `result` for the sample submission. Invalid input returns 422, and retrieval of an unknown UUID returns 404.

`GET /health/live` checks the API process. `GET /health/ready` checks PostgreSQL and access to both migrated tables, returning 503 on database failure. The API can accept jobs while RabbitMQ is down. Compose checks RabbitMQ separately. Application logs are JSON.

Use `docker compose down` to stop the stack. Named volumes retain PostgreSQL and RabbitMQ data.

### Local deployment scope

The Compose stack is intended for local development and demos. It binds the API and Mailpit UI to IPv4 loopback and keeps PostgreSQL, RabbitMQ, and Mailpit SMTP on the Compose network. The API has no authentication, per-job authorization, or request throttling. Bundled database and broker credentials are development defaults. Keep this stack off public networks. Job payloads and results, including email content, are stored in PostgreSQL and require an operator-managed retention policy. Compose runs a single PostgreSQL instance and a single RabbitMQ node.

## Send a test email

Open Swagger UI at `http://localhost:8000/docs`, select `POST /jobs`, and submit:

```json
{
  "type": "email",
  "payload": {
    "recipient": "recipient@example.com",
    "subject": "TaskFlow test email",
    "body": "Hello from the TaskFlow worker!"
  }
}
```

The payload takes one recipient address, a subject of up to 255 characters, and a plain-text body of up to 100,000 characters. The subject and body must contain non-whitespace text. Poll the returned `Location` until the job finishes. A successful result includes `accepted: true` and the email's `message_id`. Open Mailpit at `http://localhost:8025` to inspect the captured message. The bundled Mailpit instance captures mail locally.

| Environment variable | Default in Compose | Purpose |
| --- | --- | --- |
| `SMTP_HOST` | `mailpit` | SMTP server reachable from the worker. |
| `SMTP_PORT` | `1025` | SMTP port on that server. |
| `SMTP_FROM` | `taskflow@example.com` | Sender address. |
| `SMTP_TIMEOUT` | `10` | Timeout in seconds for individual SMTP socket operations. The worker timeout still bounds the whole attempt. |

The bundled setup uses an unauthenticated SMTP server. An external relay must allow the worker to send without SMTP credentials. SMTP acceptance indicates that the server took responsibility for the message. Final inbox delivery may still fail. If the server accepts a message and the worker loses the reply or crashes before committing success, a retry can send the email again. Retries reuse the same Message-ID for tracing, and SMTP servers may deliver both copies.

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

Workers also scan for expired leases. Recovery reschedules abandoned attempts that have budget remaining and fails those that have exhausted it. Completion checks the attempt number and lease so a stale worker cannot overwrite a newer attempt.

| Environment variable | Default | Purpose |
| --- | --- | --- |
| `WORKER_TIMEOUT` | `30` | Seconds allowed for an async handler invocation. |
| `WORKER_LEASE_GRACE` | `15` | Extra lease time beyond the timeout to record the outcome. |
| `WORKER_MAX_ATTEMPTS` | `3` | Total execution attempts per job, including the initial attempt. |
| `WORKER_RETRY_DELAY` | `5` | Seconds before retrying a handler failure or timeout. |
| `WORKER_RECOVERY_INTERVAL` | `5` | Seconds between scans for expired execution leases. |

### At-least-once delivery

The publisher can send the same outbox event again if a broker confirmation or database update is lost. A worker can also start a new attempt after a crash or expired lease. The database guards the job outcome, but an external service may already have accepted the first attempt. Use the job ID as a downstream idempotency key where supported. A repeated `POST /jobs` creates a fresh job, so clients should treat a timed-out submission as an unknown outcome.

## Run the integration tests

```sh
docker compose run --build --rm test
```

The test service starts PostgreSQL and RabbitMQ as needed. Tests use a temporary PostgreSQL schema and isolated RabbitMQ queues. They cover API rollback, confirmed publication, and broker recovery. End-to-end tests submit jobs through FastAPI, run the publisher and workers against real backing services, and check duplicate delivery, timeout retries, attempt exhaustion, and lease recovery. Email tests use a local SMTP test server to verify message delivery, transient failure, and retry exhaustion.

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

## Echo scalability benchmark

Run the client from the host. A separate Compose project keeps benchmark jobs and volumes apart from the normal development stack.

```sh
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-benchmark.txt
export API_PORT=18085 LOG_LEVEL=INFO PUBLISHER_POLL_INTERVAL=1
mkdir -p /tmp/taskflow-benchmark-results
docker compose -p taskflow-benchmark up --build -d --wait --scale worker=1 api publisher worker rabbitmq

for round in 1 2 3; do
  case "$round" in
    1) order="1 2 4" ;;
    2) order="4 1 2" ;;
    3) order="2 4 1" ;;
  esac
  for workers in $order; do
    docker compose -p taskflow-benchmark up -d --wait --scale worker="$workers" api publisher worker rabbitmq
    label="/tmp/taskflow-benchmark-results/r${round}-w${workers}"
    for jobs in 150 1000; do
      python scripts/load_test.py --url http://127.0.0.1:18085 --jobs "$jobs" \
        --concurrency 32 --poll-concurrency 32 --poll-interval 1 \
        --request-timeout 10 --job-timeout 90 --output "$label-$jobs.json" || exit 1
    done
  done
done
docker compose -p taskflow-benchmark stop
```

The 150-job warm-up precedes each measured 1,000-job run. The client uses separate concurrency limits for submissions and status checks and polls while other submissions are still in flight. Each run uses unique payloads and checks every returned job ID, terminal state, and echo result. The client exits unsuccessfully for missing or duplicate IDs, failed or unverified jobs, mismatched results, and missed deadlines. Ambiguous POSTs are recorded without being retried.

API percentiles measure successful POST wall time. Job completion latency runs from the start of each POST to the first terminal GET response, so it includes polling and HTTP scheduling delay. Submission rate divides accepted jobs by the time through the last POST response. Completion throughput divides terminal jobs by the time from run start through the last terminal observation. Run duration includes the submission and polling phases. All these times use the client’s monotonic clock.

### Results on December 6, 2026

The load client ran on macOS 26.7.3 on an Apple M3 Pro with 11 CPUs and 18 GiB RAM, using Python 3.15.2 and httpx 0.28.1. Docker Desktop ran Linux arm64 with 11 CPUs and about 7.65 GiB RAM, Docker Engine 27.3.1, Compose 2.30.3, Python 3.12.16, PostgreSQL 16.16, and RabbitMQ 4.4.1. The benchmark used a dedicated Compose project and its own data volumes. Other local containers shared the Docker host.

Each row shows the median of three 1,000-job runs for timing and rate, and the sum across those runs for outcomes. The first one-worker warm-up overlapped with RabbitMQ startup. That pilot and its measured batch were excluded from the comparison and replaced after the matrix with a fresh warm-up and trial.

| Workers | POST p50 / p95 / p99 (ms) | Job p50 / p95 / p99 (ms) | Submit jobs/s | Complete jobs/s | Total (s) | Succeeded / failed |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 129.27 / 694.92 / 1,001.41 | 2,024.55 / 2,816.57 / 3,151.95 | 142.07 | 121.47 | 8.233 | 3,000 / 0 |
| 2 | 123.44 / 628.93 / 982.13 | 1,995.83 / 2,818.05 / 3,163.18 | 150.31 | 117.33 | 8.523 | 3,000 / 0 |
| 4 | 103.78 / 645.04 / 942.54 | 2,370.52 / 3,302.88 / 3,613.37 | 154.29 | 133.47 | 7.493 | 3,000 / 0 |

Completion throughput ranged from 113.64 to 129.87 jobs/s with one worker, 117.21 to 126.73 with two, and 121.08 to 137.11 with four. Every measured POST returned a distinct job ID, every ID reached `succeeded`, and every echo result matched. Across the comparison, warm-ups, and pilot, the client tracked 11,500 distinct accepted IDs. PostgreSQL totals matched each run and showed one successful attempt and one published outbox entry per job. Per-worker distribution was unavailable in these historical runs. The worker CLI now emits completion records that can be attributed by container.

Four workers improved median throughput by about 10% over one worker and increased p95 completion latency by about 17%. The throughput ranges overlapped. The p95 time from job creation to the publisher recording confirmation was about 0.95–0.96 seconds across worker counts, consistent with the one-second publisher polling interval contributing to delay. The client also polled once per second, and GET and POST traffic shared the API and database. This short echo workload measures the shared pipeline under polling load. The results do not isolate worker capacity or establish a CPU or database bottleneck.

For the next benchmark, record timestamps for broker dispatch, worker claim, and terminal commit, along with worker identity. Run a separate publisher-poll-interval sweep and compare on a dedicated host with a representative job duration before choosing a worker count.

## Controlled worker crash test

On December 6, 2026, an isolated Compose project (`taskflow-crash-check`, API port `18086`) ran the normal API, outbox publisher, PostgreSQL, and RabbitMQ. Two one-off containers ran the regular worker with test-only instrumentation. The first worker's echo handler paused only for the target job, immediately after recording handler entry. The second worker used the regular echo behavior. Both used an 18-second handler timeout, a 4-second lease grace period, and a 250 ms recovery scan interval. The publisher used its default one-second poll interval.

Submitted 20 echo jobs through the API. A direct PostgreSQL query showed the target (`56caf035-4d13-460b-b090-1dd014ef1de1`) as `running` on attempt 1, with 21.501 seconds left on its lease. The test sent `SIGKILL` to the first container and verified exit code 137. The second worker received RabbitMQ's redelivery while that lease was active and skipped the handler. After lease expiry, recovery created a second outbox event, and the second worker ran the handler and committed success.

| Measurement | Observed result |
| --- | --- |
| Accepted / succeeded / failed / missing | 20 / 20 / 0 / 0 |
| Attempts | 19 jobs took one attempt. The interrupted job took two. |
| Time from issuing `docker kill` to observing `succeeded` | 22.618 seconds, including command and API polling overhead |
| Interrupted job's handler starts / returns | 2 / 1 |
| Interrupted job's confirmed outbox publications | 2 |

Every job returned its expected echo result. The initial rehearsal completed its jobs, but the report parser mixed timestamp formats, so the table uses the corrected repeat only. These timings depend on the test lease and poll intervals. They cover a process kill before the handler returned. If a worker performs an external side effect and then crashes before committing success, redelivery can repeat the effect. The database lease and attempt number protect committed job state, and handlers need a downstream idempotency key to protect external operations where supported.

The experiment used a test wrapper to record deliveries and handler entry and exit. The worker CLI now emits structured attempt records at INFO level. The historical timing includes the test wrapper and its lease overrides.

The complete automated suite passed with 42 tests in 12.72 seconds using `API_PORT=18086 docker compose -p taskflow-crash-check run --build --rm test`. The isolated containers were stopped with their volumes retained.
