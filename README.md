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

## Quick-Start: Infrastructure-Agnostic Routing with `createTxBus`

`createTxBus` is **database-, broker-, and CDC-agnostic**. Plug in any `OutboxStoreAdapter<TTx>`, `IdempotencyStore`, `DeadLetterStore<TTx>`, and **one or more** `MessageBrokerAdapter`s — whether you run PostgreSQL, MySQL, MongoDB, DynamoDB, SQLite, Redis, Kafka, SQS, RabbitMQ, NATS, or a custom store.

```ts
import { createTxBus, executeMoneyMovement } from '@txbus/core';
import type {
  DeadLetterStore,
  IdempotencyStore,
  MessageBrokerAdapter,
  OutboxStoreAdapter,
} from '@txbus/core';

// Plug in built-in adapters (@txbus/adapter-postgres, @txbus/adapter-redis,
// @txbus/adapter-memory, @txbus/adapter-kafka, @txbus/adapter-sqs, @txbus/adapter-rabbitmq)
// OR your own adapters for MySQL, MongoDB, DynamoDB, SQLite, NATS, etc.
// See `recipes/custom-adapter-template.ts` and `docs/INTEGRATION_RECIPES.md`.
declare const outbox: OutboxStoreAdapter<MyDbTx>;
declare const idempotency: IdempotencyStore; // Primary DB, Redis (optional), DynamoDB, etc.
declare const deadLetters: DeadLetterStore<MyDbTx>;
declare const primaryBroker: MessageBrokerAdapter; // Use 1 broker OR mix multiple for hybrid routing
declare const jobsBroker: MessageBrokerAdapter;
declare const notifyBroker: MessageBrokerAdapter;

const bus = createTxBus({
  outbox,
  idempotency,
  deadLetters,
  // Single-broker setup: `{ default: primaryBroker }` — or hybrid multi-broker routing:
  brokers: {
    stream: primaryBroker, // e.g., kafkaBroker(...)
    jobs: jobsBroker,      // e.g., sqsBroker(...)
    notify: notifyBroker,  // e.g., rabbitmqBroker(...) or custom adapter
  },
  routes: {
    'order.created': 'stream',
    'shipping.label': 'jobs',
    'notify.#': 'notify',
  },
  defaultBroker: 'jobs',
});

// 1. Atomic domain write + outbox enqueue inside your database's native transaction
//    (Postgres, MySQL, SQLite, MongoDB multi-doc tx, DynamoDB TransactWriteItems, etc.)
await db.transaction(async (tx) => {
  await ordersRepo.insertInTx(tx, { id: orderId, status: 'PENDING_PAYMENT', amountCents: 4999 });
  await bus.enqueueInTx(tx, {
    destination: 'order.created',
    partitionKey: orderId,
    idempotencyKey: `order-created-${orderId}`,
    payload: { orderId, amountCents: 4999, orderCreatedAt: new Date().toISOString() },
  });
});

// 2. Background relay polls outbox with lease-fenced claiming -> publishes -> marks published
//    (Zero CDC / Debezium / WAL replication slots required — works on any DB!)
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
    findExistingLocalRecord: () => paymentsRepo.findByOrderId(orderId),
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
      db.transaction(async (tx) => {
        const payment = await paymentsRepo.insertInTx(tx, { orderId, chargeId: charge.id });
        await bus.enqueueInTx(tx, {
          destination: 'shipping.label',
          payload: { orderId, paymentId: payment.id },
        });
        return payment;
      }),
  });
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
