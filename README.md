# TxBus

**Own-Your-Code Transactional Messaging Building Blocks for Node.js & TypeScript.**

TxBus is a fault-tolerant, adapter-based messaging toolkit built for systems where dropping a message or double-charging a customer is unacceptable. Instead of locking you into a monolithic framework or wrapping every SDK in heavy runtime dependencies, TxBus gives you composable, strictly typed building blocks you can **install as workspace packages** or **clone and vendor directly** into your codebase.

## Philosophy

- **Pit of Success defaults**: Transactional outbox, ack-last delivery, owner-fenced leases (`workerId` / `fenceToken`), bounded RabbitMQ prefetch, Quorum Queues, and Kafka batch offset guards are enforced by default.
- **Zero DB, CDC, or broker lock-in**: `@txbus/core` has zero database or broker dependencies — it only speaks 4 small interfaces (`OutboxStoreAdapter<TTx>`, `IdempotencyStore`, `DeadLetterStore<TTx>`, `MessageBrokerAdapter`). `OutboxRelay` uses portable lease-fenced polling (**no CDC, Debezium, or WAL replication required**), so it works on PostgreSQL, MySQL, MongoDB, DynamoDB, SQLite, or any transactional store. External clients use minimal structural interfaces — bring `pg`, Prisma, Drizzle, `ioredis`, `node-redis`, `kafkajs`, `@aws-sdk/client-sqs`, `amqplib`, or your own driver at whatever version your app already uses.
- **Single-broker or hybrid routing**: Start with a single broker (SQS-only, Kafka-only, RabbitMQ-only, or a custom adapter) or route high-throughput streams to Kafka, slow/flaky jobs to SQS, and priority/wildcard notifications to RabbitMQ from one unified `createTxBus` API.
- **Zero-infra testing & live Docker sandbox**: `@txbus/adapter-memory` ships deterministic clocks, simulated crash profiles (`sqs`, `rabbitmq`, `kafka`), and reusable contract suites (`verifyOutboxStoreContract`, `verifyIdempotencyStoreContract`, `verifyDeadLetterStoreContract`), while `live-demo/` runs the full stack against real Postgres, Redis, Redpanda, LocalStack, and RabbitMQ.

## Architecture

```mermaid
flowchart LR
  App["App Service<br/>(Any DB Transaction)"] -->|"enqueueInTx()"| Outbox[("Outbox Store<br/>(Any DB w/ Tx — No CDC)")]
  Outbox -->|"claimBatch() + lease"| Relay["OutboxRelay<br/>(Lease-Fenced Polling)"]
  Relay -->|"RouteResolver"| Router{"Single or Hybrid Router"}

  Router -->|"order.created"| Kafka["Kafka<br/>(Ordered Partitions + Replay)"]
  Router -->|"shipping.label"| SQS["AWS SQS<br/>(Visibility Heartbeat + Redrive)"]
  Router -->|"notify.*"| Rabbit["RabbitMQ / Custom<br/>(Quorum / Priority / Topic & Headers)"]

  Kafka -->|"batch.lastOffset() after settle"| Consumer["Idempotent Consumers<br/>(createIdempotencyMiddleware +<br/>executeMoneyMovement)"]
  SQS -->|"deleteMessage() last"| Consumer
  Rabbit -->|"ack() last"| Consumer

  Consumer -->|"NonRetryableError / maxRetries"| DLQ["Broker DLQ"]
  DLQ -->|"DlqRemediationWorker"| DlqTable[("Dead-Letter Store<br/>(Any DB)")]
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

## Quick-Start: Microservices with `createTxBus` (DB-, Broker-, and CDC-Agnostic)

**Each microservice creates its own `createTxBus(...)` instance** with only the store(s) and broker(s) it owns — **never share a `TxBus` instance, process, or database across services**. Services connect strictly over the broker(s) using shared destination names (e.g., `'order.created'`) and TxBus wire headers (`x-txbus-idempotency-key`, `x-txbus-original-occurred-at`, `x-txbus-correlation-id`).

`createTxBus` is **database-, broker-, and CDC-agnostic**: plug in any `OutboxStoreAdapter<TTx>`, `IdempotencyStore`, `DeadLetterStore<TTx>`, and **one or more** `MessageBrokerAdapter`s (PostgreSQL, MySQL, MongoDB, DynamoDB, SQLite, Redis, Kafka, SQS, RabbitMQ, NATS, or custom).

### Service A — `order-service` (own process & DB, publishes events)

```ts
import { createTxBus } from '@txbus/core';

// Order Service owns its own DB + Outbox and only connects to the broker(s) it publishes to
const orderBus = createTxBus({
  outbox: orderDbOutbox,             // Any OutboxStoreAdapter<OrderDbTx> (Postgres, MySQL, Mongo, DynamoDB...)
  brokers: { stream: kafkaAdapter }, // Single broker or multiple brokers for hybrid routing
  routes: { 'order.created': 'stream' },
});

// 1. Atomic domain write + outbox enqueue inside Order Service's own DB transaction
await orderDb.transaction(async (tx) => {
  await ordersRepo.insertInTx(tx, { id: orderId, status: 'PENDING_PAYMENT', amountCents: 4999 });
  await orderBus.enqueueInTx(tx, {
    destination: 'order.created',
    partitionKey: orderId,
    idempotencyKey: `order-created-${orderId}`,
    payload: { orderId, amountCents: 4999, orderCreatedAt: new Date().toISOString() },
  });
});

// 2. Order Service's OutboxRelay polls its own outbox (zero CDC/WAL required) -> publishes to broker
const relay = orderBus.createRelay({ publishConcurrency: 4 });
relay.start();
```

### Service B — `payment-service` (separate repo/container & own DB, consumes + publishes downstream)

```ts
import { createTxBus, executeMoneyMovement } from '@txbus/core';

// Payment Service creates its OWN bus, with its OWN DB (can even be a different DB engine!)
const paymentBus = createTxBus({
  outbox: paymentDbOutbox,
  idempotency: paymentIdempotency, // Payment DB, Redis (optional), DynamoDB, etc.
  deadLetters: paymentDeadLetters,
  brokers: {
    stream: kafkaAdapter,          // Reads "order.created" published by order-service
    jobs: sqsAdapter,              // Publishes "shipping.label" to fulfillment-service
    notify: rabbitAdapter,         // Publishes "notify.#" to notification-service
  },
  routes: {
    'order.created': 'stream',
    'shipping.label': 'jobs',
    'notify.#': 'notify',
  },
  defaultBroker: 'jobs',
});

// 3. Idempotent money-moving consumer with local ledger check + >24h reconciliation
await paymentBus.subscribe('order.created', async (msg) => {
  const { orderId, amountCents, orderCreatedAt } = msg.payload as {
    orderId: string;
    amountCents: number;
    orderCreatedAt: string;
  };
  await executeMoneyMovement({
    externalIdempotencyKey: `charge-order-${orderId}`,
    headers: msg.headers, // wire headers preserve x-txbus-original-occurred-at & x-txbus-replayed-from
    messageTimestamp: new Date(orderCreatedAt), // domain timestamp — never bare broker delivery msg.timestamp
    findExistingLocalRecord: () => paymentsRepo.findByOrderId(orderId),
    executeExternalEffect: (key) =>
      stripe.charges.create(
        { amount: amountCents, currency: 'usd', metadata: { orderId } },
        { idempotencyKey: key },
      ),
    reconcileExternalProvider: async () => {
      const res = await stripe.charges.search({ query: `metadata['orderId']:'${orderId}'` });
      return res.data[0] ?? null;
    },
    commitInTransaction: (charge) =>
      paymentDb.transaction(async (tx) => {
        const payment = await paymentsRepo.insertInTx(tx, { orderId, chargeId: charge.id });
        // Atomic fan-out: enqueue downstream events for multiple microservices in one DB tx
        await paymentBus.enqueueBatchInTx(tx, [
          {
            destination: 'shipping.label', // -> SQS (fulfillment-service)
            payload: { orderId, paymentId: payment.id },
          },
          {
            destination: 'notify.vip',     // -> RabbitMQ (notification-service)
            priority: 9,
            payload: { orderId, paymentId: payment.id, amountCents },
          },
        ]);
        return payment;
      }),
  });
});

paymentBus.createRelay({ publishConcurrency: 4 }).start();
```

### Service C — `notification-service` (consumer-only microservice, zero outbox table needed)

```ts
import { createTxBus } from '@txbus/core';

// Consumer-only services omit `outbox` completely — just pass broker(s) + optional idempotency store
const notifyBus = createTxBus({
  idempotency: notifyIdempotency,
  brokers: { notify: rabbitAdapter },
  routes: { 'notify.#': 'notify' },
});

await notifyBus.subscribe('notify.vip', async (msg) => {
  await sendVipEmail(msg.payload);
});
```

> **Zero CDC Required & Any Infrastructure**: `OutboxRelay` uses portable lease-fenced polling (`claimBatch`) — **no Debezium, no Postgres WAL logical replication slots, and no binlog connectors required**. Built-in adapters cover PostgreSQL, Redis (optional fast-path), Kafka, AWS SQS/SNS, RabbitMQ, and In-Memory; for MySQL, MongoDB, DynamoDB, SQLite, or another broker, copy [`recipes/custom-adapter-template.ts`](recipes/custom-adapter-template.ts) and verify it with `@txbus/adapter-memory`'s contract suites (`verifyOutboxStoreContract`, `verifyIdempotencyStoreContract`, `verifyDeadLetterStoreContract`). For concrete Postgres + Kafka/SQS/RabbitMQ wiring, see [`recipes/`](recipes/README.md) and [`docs/INTEGRATION_RECIPES.md`](docs/INTEGRATION_RECIPES.md).
>
> **>24h Stale Replay Guard**: `@txbus/core` stamps `x-txbus-original-occurred-at` on `buildOutboxMessage` (and `DeadLetterStore.replayInTx` preserves it across DLQ replays), uses a conservative **23-hour** window against Stripe's 24h idempotency cache, and force-reconciles whenever `x-txbus-replayed-from` is present.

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

Run real **PostgreSQL**, **Redis**, **Redpanda (Kafka)**, **LocalStack (SNS + SQS)**, and **RabbitMQ** locally with an interactive System Design Guide UI ([`live-demo/README.md`](live-demo/README.md)):

![TxBus Live Demo Walkthrough — Optimal Hybrid Flow, Dual-Write Crash & Automatic Remediation](docs/images/demo-walkthrough.gif)

<details>
<summary>View individual high-resolution screenshots (Overview · Dual-Write Crash · Automatic Remediation)</summary>

| Stage | Screenshot |
| --- | --- |
| **1. Optimal Hybrid Flow & Step Scrubber** | ![TxBus Optimal Hybrid Overview](docs/images/demo-overview.png) |
| **2. Dual-Write Crash (`worker:after_stripe`) + Code Breakpoint Inspector** | ![TxBus Dual-Write Crash & Next Remediation](docs/images/demo-crash-remediation.png) |
| **3. Automatic Remediation (`0 double-charges`)** | ![TxBus Automatic Remediation](docs/images/demo-remediated.png) |

</details>

```bash
npm run live-demo
# Tear down containers & volumes:
npm run live-demo:down
```

- **4 live architecture modes** (`http://localhost:3000`): `sqs` (SNS->SQS fan-out), `kafka` (consumer groups + `orders.dlq`), `rabbitmq` (`txbus.events` Quorum + Priority queues + DLX), and `optimal` (Kafka + SQS + RabbitMQ hybrid).
- **Interactive step scrubber**: Watch at `Auto (1s)` or switch to manual `Step` mode (`← Prev` / `Next →`), with numbered hop trails, **Why** explanations, and red **Failure** -> emerald **Remediation** callouts.
- **Per-line Code Crash Inspector**: Click any `⚡` node (`API Gateway / Security`, `Order API`, `Outbox Relay`, `Fraud & Risk`, `Payment + Stripe`, `Fulfillment + Stock`) to arm exact crash lines and observe real rollback, lease recovery, deterministic `0 double-charge` reconciliation, and transactional DLQ replay.
- **Live Redis toggle**: Switch between `RedisIdempotencyStore` (fast-path) and `PostgresIdempotencyStore` (DB fallback) on the fly.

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
