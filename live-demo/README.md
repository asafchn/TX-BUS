# TxBus Live Interactive Demo

Real end-to-end money-moving pipelines powered by `@txbus/*` across **PostgreSQL**, **Redis**, **Redpanda (Kafka)**, **LocalStack (SNS + SQS)**, and **RabbitMQ** — zero mocked brokers or databases.

## Quick Start

From the repository root:

```bash
npm run live-demo
# or: docker compose -f live-demo/docker-compose.yml up --build
```

## Ports & UIs

| Service | URL | Purpose |
| --- | --- | --- |
| Live Demo UI | http://localhost:3000 | Interactive topology, crash injection & metrics |
| Demo API + SSE | http://localhost:4000 | HTTP API & `/api/events` stream |
| RabbitMQ Management | http://localhost:15672 | Queues, DLX & Priority Queues (`txbus` / `txbus`) |
| Redpanda Kafka | `localhost:19092` | External Kafka bootstrap |
| LocalStack SQS+SNS | http://localhost:4566 | `order-events`, `shipping-q`, `shipping-dlq`, etc. |
| PostgreSQL | `localhost:5432` | `txbus_outbox`, `txbus_dead_letters`, `txbus_idempotency` |

## Modes & Crash Injection

- **Modes (`POST /api/config`)**: `sqs` (SNS->SQS fan-out), `kafka` (4 consumer groups + `orders.dlq`), `rabbitmq` (`txbus.events` Quorum + Priority queues + DLX), `optimal` (Kafka + SQS + RabbitMQ hybrid routing).
- **Redis Toggle**: Switch `redisEnabled` live between `RedisIdempotencyStore` (OPT fast-path) and `PostgresIdempotencyStore` (MUST fallback).
- **Crash Points**: Arm `api` (pre-commit abort + retry), `relay` (post-publish pre-mark crash + duplicate dedupe), `worker` (post-Stripe pre-DB-commit crash + 0 double charge), or `down` (3x shipping failure -> real DLQ -> `POST /api/dlq/replay`).
