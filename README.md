# TxBus

**Own-Your-Code Transactional Messaging Building Blocks for Node.js & TypeScript.**

TxBus is a fault-tolerant, adapter-based messaging toolkit built for systems where dropping a message or double-charging a customer is unacceptable. Instead of locking you into a monolithic framework or wrapping every SDK in heavy runtime dependencies, TxBus gives you composable, strictly typed building blocks you can **install as workspace packages** or **clone and vendor directly** into your codebase.

## Philosophy

- **Pit of Success defaults**: Transactional outbox, ack-last delivery, owner-fenced leases (`workerId` / `fenceToken`), bounded RabbitMQ prefetch, Quorum Queues, and Kafka batch offset guards are enforced by default.
- **Zero broker/ORM lock-in**: External clients are accepted via minimal structural interfaces (`SqlExecutor`, `RedisLikeClient`, `KafkaClientLike`, `SqsTransport`, `AmqpConfirmChannelLike`) — bring `pg`, Prisma, Drizzle, `ioredis`, `node-redis`, `kafkajs`, `@aws-sdk/client-sqs`, or `amqplib` at whatever version your app already uses.
- **Hybrid routing out of the box**: Route high-throughput event streams to Kafka, slow/flaky background jobs to SQS, and priority or wildcard/headers notifications to RabbitMQ from one unified `createTxBus` API.
- **Zero-infra testing & live Docker sandbox**: `@txbus/adapter-memory` ships deterministic clocks, simulated crash profiles (`sqs`, `rabbitmq`, `kafka`), and reusable contract suites (`verifyOutboxStoreContract`, `verifyIdempotencyStoreContract`, `verifyDeadLetterStoreContract`), while `live-demo/` runs the full stack against real Postgres, Redis, Redpanda, LocalStack, and RabbitMQ.

## Architecture

```mermaid
flowchart LR
  App["App Service<br/>(DB Transaction)"] -->|"enqueueInTx()"| Outbox[("txbus_outbox<br/>(Postgres / Memory)")]
  Outbox -->|"claimBatch() + lease"| Relay["OutboxRelay<br/>(markPublished after confirm)"]
  Relay -->|"RouteResolver"| Router{"Hybrid Router"}

  Router -->|"order.created"| Kafka["Kafka<br/>(Ordered Partitions + Replay)"]
  Router -->|"shipping.label"| SQS["AWS SQS<br/>(Visibility Heartbeat + Redrive)"]
  Router -->|"notify.*"| Rabbit["RabbitMQ<br/>(Quorum / Priority / Topic & Headers)"]

  Kafka -->|"batch.lastOffset() after settle"| Consumer["Idempotent Consumers<br/>(createIdempotencyMiddleware +<br/>executeMoneyMovement)"]
  SQS -->|"deleteMessage() last"| Consumer
  Rabbit -->|"ack() last"| Consumer

  Consumer -->|"NonRetryableError / maxRetries"| DLQ["Broker DLQ"]
  DLQ -->|"DlqRemediationWorker"| DlqTable[("txbus_dead_letters")]
  DlqTable -->|"ReplayController.replayInTx()"| Outbox
```

## Building-Block Packages & Resources

| Component | Path | Responsibility |
| --- | --- | --- |
| `@txbus/core` | [`packages/core`](packages/core/src/index.ts) | `createTxBus`, `OutboxRelay`, `RouteResolver`, `executeMoneyMovement`, `createHttpIdempotencyGuard`, middleware, `DlqRemediationWorker`, `ReplayController`, `recommendBroker` |
| `@txbus/adapter-memory` | [`packages/adapter-memory`](packages/adapter-memory/src/index.ts) | `MemoryDatabase`, `MemoryOutboxStore`, `MemoryIdempotencyStore`, `MemoryDeadLetterStore`, `MemoryBrokerAdapter`, `ManualClock`, store contract suites |
| `@txbus/adapter-postgres` | [`packages/adapter-postgres`](packages/adapter-postgres/src/index.ts) | `PostgresOutboxStore` (`FOR UPDATE SKIP LOCKED`), `PostgresIdempotencyStore`, `PostgresDeadLetterStore`, `withPostgresTransaction`, SQL migration |
| `@txbus/adapter-redis` | [`packages/adapter-redis`](packages/adapter-redis/src/index.ts) | `RedisIdempotencyStore` with Lua-fenced `complete`, `release`, `extendLease`, plus `adaptNodeRedis` |
| `@txbus/adapter-kafka` | [`packages/adapter-kafka`](packages/adapter-kafka/src/index.ts) | `KafkaBrokerAdapter` with concurrent `eachBatch` high-water-mark guard, heartbeat loop, and manual `offset + 1` commits |
| `@txbus/adapter-sqs` | [`packages/adapter-sqs`](packages/adapter-sqs/src/index.ts) | `SqsBrokerAdapter`, `createPrioritySqsConsumer` (VIP/Standard anti-starvation), `SnsFanoutPublisher`, `fromAwsSqsClient`, `fromAwsSnsClient` |
| `@txbus/adapter-rabbitmq` | [`packages/adapter-rabbitmq`](packages/adapter-rabbitmq/src/index.ts) | `RabbitMqBrokerAdapter`, Quorum/Priority/TTL-retry topology helpers, Topic/Headers bindings, publisher confirms |
| Integration Recipes | [`recipes/`](recipes/README.md) | Copy-ready wiring patterns & custom adapter template |
| In-Memory E2E Demo | [`examples/ecommerce-money-flow`](examples/ecommerce-money-flow/src/index.ts) | Zero-infra runnable hybrid checkout -> Stripe charge -> shipping -> notification -> crash & DLQ replay walkthrough |
| Live Docker Demo | [`live-demo/`](live-demo/README.md) | Interactive UI + real Postgres, Redis, Redpanda (Kafka), LocalStack (SNS+SQS), and RabbitMQ with live crash injection |

## Quick-Start: Hybrid Routing with `createTxBus`

```ts
import { createTxBus, executeMoneyMovement } from '@txbus/core';
import {
  postgresDeadLetters,
  postgresIdempotency,
  postgresOutbox,
  withPostgresTransaction,
} from '@txbus/adapter-postgres';
import { kafkaBroker } from '@txbus/adapter-kafka';
import { sqsBroker, fromAwsSqsClient } from '@txbus/adapter-sqs';
import { rabbitmqBroker } from '@txbus/adapter-rabbitmq';

const bus = createTxBus({
  outbox: postgresOutbox(pool),
  idempotency: postgresIdempotency(pool),
  deadLetters: postgresDeadLetters(pool),
  brokers: {
    kafka: kafkaBroker({ client: kafkaJsClient }),
    sqs: sqsBroker({
      transport: fromAwsSqsClient(sqsClient),
      queueUrls: { 'shipping.label': process.env.SHIPPING_SQS_URL! },
      dlqUrls: { 'shipping.label': process.env.SHIPPING_DLQ_URL! },
    }),
    rabbit: rabbitmqBroker({ channel: amqpConfirmChannel }),
  },
  routes: {
    'order.created': 'kafka',
    'shipping.label': 'sqs',
    'notify.#': 'rabbit',
  },
  defaultBroker: 'sqs',
});

// 1. Atomic domain write + outbox enqueue inside one DB transaction
await withPostgresTransaction(pool, async (tx) => {
  await tx.query('INSERT INTO orders (id, status, amount_cents) VALUES ($1, $2, $3)', [
    orderId,
    'PENDING_PAYMENT',
    4999,
  ]);
  await bus.enqueueInTx(tx, {
    destination: 'order.created',
    partitionKey: orderId,
    idempotencyKey: `order-created-${orderId}`,
    payload: { orderId, amountCents: 4999, orderCreatedAt: new Date().toISOString() },
  });
});

// 2. Background relay publishes from outbox -> resolved broker -> marks published
const relay = bus.createRelay({ publishConcurrency: 4 });
relay.start();

// 3. Idempotent money-moving consumer with local ledger check + >24h reconciliation
await bus.subscribe('order.created', async (msg) => {
  const { orderId, amountCents, orderCreatedAt } = msg.payload as {
    orderId: string;
    amountCents: number;
    orderCreatedAt: string;
  };
  await executeMoneyMovement({
    externalIdempotencyKey: `charge-order-${orderId}`,
    headers: msg.headers, // preserves x-txbus-original-occurred-at & x-txbus-replayed-from
    messageTimestamp: new Date(orderCreatedAt), // domain timestamp — never bare broker delivery msg.timestamp
    findExistingLocalRecord: () => findPaymentByOrderId(pool, orderId),
    executeExternalEffect: (key) =>
      stripe.charges.create(
        { amount: amountCents, currency: 'usd', metadata: { orderId } },
        { idempotencyKey: key },
      ),
    // Stripe cannot search by idempotencyKey; reconcile via orderId stored in charge metadata
    reconcileExternalProvider: async () => {
      const res = await stripe.charges.search({ query: `metadata['orderId']:'${orderId}'` });
      return res.data[0] ?? null;
    },
    commitInTransaction: (charge) =>
      withPostgresTransaction(pool, async (tx) => {
        const payment = await insertPaymentInTx(tx, orderId, charge.id);
        await bus.enqueueInTx(tx, {
          destination: 'shipping.label',
          payload: { orderId, paymentId: payment.id },
        });
        return payment;
      }),
  });
});
```

> **>24h Stale Replay Guard**: `@txbus/core` stamps `x-txbus-original-occurred-at` on `buildOutboxMessage` (and preserves it in `PostgresDeadLetterStore.replayInTx`), uses a conservative **23-hour** window against Stripe's 24h idempotency cache, and force-reconciles whenever `x-txbus-replayed-from` is present.

## Broker Decision "Finger Rules"

Use `recommendBroker(requirements)` or these rules of thumb:

| Workload Requirement | Recommended Broker | TxBus Polyfills / Guardrails |
| --- | --- | --- |
| Event streaming, offset replay, multi-consumer groups, strict per-key ordering | **Kafka** | `@txbus/core` polyfills exponential backoff retries, DLQ publishing, and idempotency; `KafkaBrokerAdapter` enforces `batch.lastOffset()` resolution after `Promise.all` |
| Slow or flaky background jobs, AWS microservices, long tasks up to 12h | **AWS SQS** | Auto visibility heartbeat (`autoExtendVisibility`), delete-last, exponential `ChangeMessageVisibility` backoff, VIP/Standard priority consumer (`createPrioritySqsConsumer`), `SnsFanoutPublisher` |
| Native priority queues (`1..10`), wildcard (`*`, `#`) or headers routing | **RabbitMQ** | Quorum Queues (`x-delivery-limit`), bounded Classic Priority Queues (`x-max-priority: 1..10` + auto TTL retries), low prefetch (`5` / `1`), publisher confirms (`waitForConfirms`), dedicated `headersExchange` |

## Crash-Window Summary

| Failure Mode | RabbitMQ (`RabbitMqBrokerAdapter`) | Kafka (`KafkaBrokerAdapter`) | AWS SQS (`SqsBrokerAdapter`) |
| --- | --- | --- | --- |
| **Hard Pod Crash** (`SIGKILL` / OOM before handler finishes) | Channel closes without `ack`; broker redelivers unacked message (`redelivered: true`, `x-delivery-count` increments on Quorum Queues). | Offset is never committed (`autoCommit: false`, `eachBatchAutoResolve: false`). *Gap*: Kafka has no native crash counter/DLQ, so an OOM/`SIGKILL` poison pill crash-loops until manual intervention or external attempt tracking. | `deleteMessage` never ran; message reappears after `VisibilityTimeout` (`ApproximateReceiveCount` increments until SQS `RedrivePolicy` moves it to DLQ). |
| **Thrown `RetryableError` / `Error`** | Requeues for Quorum `x-delivery-limit` OR publishes to `<queue>.retry.<delayMs>` + `waitForConfirms()` before acking original (auto-enabled on Priority Queues). | `createRetryAndDlqMiddleware` retries in-process with jittered backoff; if exhausted, calls `publishToDlq` before resolving offset so the partition never stalls. | Never deletes; calls `changeMessageVisibility` with exponential backoff (`baseBackoffSeconds`..`maxBackoffSeconds`). |
| **Thrown `NonRetryableError`** | Via `bus.subscribe()`: `createRetryAndDlqMiddleware` calls `publishToDlq` before returning. Direct adapter `subscribe()`: immediately `nack(msg, false, false)` -> DLX. | `createRetryAndDlqMiddleware` skips retries, calls `publishToDlq` to `${topic}.dlq`, and returns cleanly so the offset commits past the poison message. | Via `bus.subscribe()`: `createRetryAndDlqMiddleware` calls `publishToDlq` (matching `'topic.dlq'` or `'topic'` in `dlqUrls`). Direct adapter `subscribe()`: sends to `dlqUrls` + deletes, or leaves un-deleted for SQS `RedrivePolicy`. |

## Live Multi-Broker Docker Demo

Run real **PostgreSQL**, **Redis**, **Redpanda (Kafka)**, **LocalStack (SNS + SQS)**, and **RabbitMQ** locally with an interactive web dashboard ([`live-demo/README.md`](live-demo/README.md)):

```bash
npm run live-demo
# Tear down containers & volumes:
npm run live-demo:down
```

- **4 live architecture modes** (`http://localhost:3000`): `sqs` (SNS->SQS fan-out), `kafka` (4 consumer groups + `orders.dlq`), `rabbitmq` (`txbus.events` Quorum + Priority queues + DLX), and `optimal` (Kafka + SQS + RabbitMQ hybrid).
- **Live Redis toggle**: Switch between `RedisIdempotencyStore` (fast-path) and `PostgresIdempotencyStore` (DB fallback) while traffic is flowing.
- **Clickable crash injection**: Arm `api` (pre-commit abort), `relay` (post-publish pre-mark crash), `worker` (post-Stripe pre-DB-commit crash with 0 double charges), or `down` (3x shipping failure -> real DLQ -> transactional replay).

## Documentation & AI Coding Agents

- **AI Coding Agents**: Read [`AGENTS.md`](AGENTS.md) first for non-negotiable reliability invariants, clone-and-fit integration steps, and verification commands.
- **Crash Windows & Dual-Write Proofs**: [`docs/CRASH_WINDOWS.md`](docs/CRASH_WINDOWS.md)
- **Hybrid Architecture, Scaling & Capability Matrix**: [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md)
- **Clone-and-Adjust Recipes (Prisma, Drizzle, `pg`, `ioredis`, `node-redis`, AWS SDK v3, `kafkajs`, `amqplib`)**: [`docs/INTEGRATION_RECIPES.md`](docs/INTEGRATION_RECIPES.md)
- **Contributing**: [`CONTRIBUTING.md`](CONTRIBUTING.md)

## Verification

```bash
npm install
npm run typecheck
npm run build
npm test
npm run demo
```
