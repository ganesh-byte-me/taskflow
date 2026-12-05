# TaskFlow MVP Architecture

Use **Postgres as the source of truth for job state** and **RabbitMQ to deliver job IDs to workers**. Run the FastAPI service, an outbox publisher, and the worker as separate processes that share one Python codebase.

## Components

| Component | Responsibility |
| --- | --- |
| **FastAPI** | `POST /jobs` validates a registered job type and its payload, then returns `202 Accepted` with a job ID. `GET /jobs/{id}` returns status and any result or error. |
| **Postgres** | Stores jobs, attempt counts, results, errors, and execution leases. An outbox table holds messages awaiting publication. |
| **Outbox publisher** | Polls for due outbox entries, publishes job IDs to RabbitMQ, and marks entries sent after broker confirmation. |
| **RabbitMQ** | Holds job IDs in a durable queue. Workers use manual acknowledgments so unacknowledged messages can be redelivered. |
| **Worker** | Claims jobs atomically in Postgres, runs registered handlers, records outcomes, and schedules retries. A periodic recovery loop requeues jobs with expired execution leases. |

## Data flow

1. **Submit.** FastAPI inserts a `queued` job and its outbox entry in one Postgres transaction. Once that commits, the API returns the job ID.
2. **Dispatch.** The publisher sends the job ID as a persistent RabbitMQ message, waits for broker confirmation, then marks the outbox entry sent.
3. **Execute.** A worker receives the ID and atomically claims the job with an execution lease. It loads the payload from Postgres and runs the handler. The worker acknowledges duplicate deliveries for jobs that are already claimed or finished and skips the handler.
4. **Finish or retry.** The worker commits `succeeded` or `failed` before acknowledging the message. For a retryable failure, it returns the job to `queued` and inserts a delayed outbox entry in the same transaction. After the attempt limit, it records `failed`.
5. **Check status.** The client polls `GET /jobs/{id}` for `queued`, `running`, `succeeded`, or `failed`.

TaskFlow should assume **at-least-once execution**. If a worker completes an external side effect and crashes before recording success, a retry can repeat that effect. Handlers that call external systems should use the job ID as an idempotency key wherever the destination supports it.
