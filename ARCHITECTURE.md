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
| **SMTP server** | Accepts messages from the email handler. Compose uses Mailpit for local testing. |

## Architecture diagram

```mermaid
flowchart LR
    Client -->|Submit and check status| API[FastAPI]
    API -->|Write job and outbox in one transaction| DB[(PostgreSQL)]
    DB -->|Due outbox events| Publisher[Outbox publisher]
    Publisher -->|Persistent job ID| MQ[RabbitMQ]
    MQ -->|Publisher confirmation| Publisher
    Publisher -->|Record confirmed publication| DB
    MQ -->|Deliver job ID| Worker[Worker replicas]
    Worker -->|Claim, finish, retry, recover leases| DB
    Worker -->|Acknowledge after database decision| MQ
    Worker -->|Email handler| SMTP[SMTP relay or local Mailpit]
```

## Data flow

1. **Submit.** FastAPI inserts a `queued` job and its outbox entry in one Postgres transaction. Once that commits, the API returns the job ID.
2. **Dispatch.** The publisher sends the job ID as a persistent RabbitMQ message, waits for broker confirmation, then marks the outbox entry sent.
3. **Execute.** A worker atomically claims a due, queued job, increments its attempt counter, and takes a lease. It runs the handler using the payload from PostgreSQL. A delivery for a running, finished, or delayed job is acknowledged without invoking the handler.
4. **Finish or retry.** The worker checks the current attempt and lease before recording an outcome. It commits the result or a delayed retry and its outbox event before acknowledging the delivery. Recovery uses row locks to reschedule expired attempts or fail them when the attempt limit is exhausted.
5. **Check status.** The client polls `GET /jobs/{id}` for `queued`, `running`, `succeeded`, or `failed`.

## Delivery guarantees

RabbitMQ delivery and worker execution are **at least once**. If the broker accepts a publish and the publisher loses the confirmation or fails to record it, the same outbox event may be published again. The database claim prevents competing deliveries from starting the same current attempt. An expired lease can trigger a new attempt, and the old attempt cannot overwrite its outcome.

An external side effect may already have happened when a worker loses its lease or fails to commit success. Use the job ID as a downstream idempotency key where supported. SMTP retries reuse the same Message-ID for tracing, and the receiving server may deliver both copies. Retrying a submission with an unknown HTTP outcome may create a separate job ID and repeat the operation.
