# Integration Recipes (Clone, Vendor, or Install)

TxBus has **zero runtime dependencies** on database drivers, ORMs, CDC connectors, Redis clients, or broker SDKs. Every integration point is a small structural TypeScript interface (`OutboxStoreAdapter<TTx>`, `IdempotencyStore`, `DeadLetterStore<TTx>`, `MessageBrokerAdapter`), so you can adopt TxBus incrementally on **any database and any broker stack** without CDC/WAL replication.

> **Not using PostgreSQL?** PostgreSQL is just one built-in adapter. Because `OutboxRelay` uses portable lease-fenced polling (`claimBatch`) with **zero CDC/Debezium requirements**, you can run TxBus on **MySQL, MariaDB, SQL Server, SQLite, MongoDB (multi-document transactions), DynamoDB (`TransactWriteItems`), or any transactional datastore** by implementing the small interfaces in [`recipes/custom-adapter-template.ts`](../recipes/custom-adapter-template.ts) and validating them with the [Section 4 contract suites](#4-production-composition-root-recipes--custom-adapters).

---

## Option A vs. Option B: Install Packages or Vendor Source

### Option A: Workspace / Package Imports
Install or link `@txbus/core` plus only the adapters your service uses:
- Storage: `@txbus/adapter-postgres` and/or `@txbus/adapter-redis`
- Brokers: `@txbus/adapter-kafka`, `@txbus/adapter-sqs`, `@txbus/adapter-rabbitmq`
- Testing: `@txbus/adapter-memory` (devDependency)

### Option B: Clone-and-Copy Vendoring ("Own Your Code")
If your team prefers zero third-party messaging dependencies in `package.json`:
1. Copy `packages/core/src/` into `src/lib/txbus/core/`.
2. Copy only the adapter folders you need into sibling directories (e.g., `src/lib/txbus/postgres/` from `packages/adapter-postgres/src/`, and `src/lib/txbus/sqs/` from `packages/adapter-sqs/src/`).
3. Copy `packages/adapter-postgres/sql/001_txbus_schema.sql` into your database migrations directory.
4. Rewrite `@txbus/core` imports in the copied adapter files to `../core/index.js`.
5. Preserve `.js` extensions on relative imports and `import type` syntax (`verbatimModuleSyntax: true`, `"moduleResolution": "NodeNext"`).

---

## 1. Built-In PostgreSQL Adapter & Driver Bridging (Optional)

### Apply the Schema Migration
Run [`packages/adapter-postgres/sql/001_txbus_schema.sql`](../packages/adapter-postgres/sql/001_txbus_schema.sql) (or load `TXBUS_POSTGRES_MIGRATION_SQL` / `getPostgresMigrationSql('your_schema')` from `@txbus/adapter-postgres`). It creates:
- `txbus_outbox` (with partial index `idx_txbus_outbox_pending` on `created_at ASC WHERE published_at IS NULL AND dead_lettered_at IS NULL`)
- `txbus_dead_letters`
- `txbus_idempotency` (with `idx_txbus_idempotency_expires_at`)

### `pg` (`Pool` / `PoolClient`)
`pg.Pool` and `pg.PoolClient` satisfy `SqlPoolLike` and `SqlExecutor` directly—no wrapper needed:

```ts
import { Pool } from 'pg';
import {
  postgresOutbox,
  postgresIdempotency,
  postgresDeadLetters,
  withPostgresTransaction,
} from '@txbus/adapter-postgres';

const pool = new Pool({ connectionString: process.env.DATABASE_URL });
const outbox = postgresOutbox(pool);
const idempotency = postgresIdempotency(pool);
const deadLetters = postgresDeadLetters(pool);

await withPostgresTransaction(pool, async (tx) => {
  await tx.query('UPDATE accounts SET balance = balance - $1 WHERE id = $2', [100, accountId]);
  await bus.enqueueInTx(tx, { destination: 'ledger.debited', payload: { accountId, amount: 100 } });
});
```

### Prisma (`PrismaClient` / Transaction Client)
Bridge Prisma's `$queryRawUnsafe` into `SqlExecutor` so domain writes via `prisma.<model>` and `bus.enqueueInTx(tx, ...)` share the exact same `$transaction` connection:

```ts
import type { SqlExecutor, SqlQueryResult } from '@txbus/adapter-postgres';

function prismaTxToSqlExecutor(tx: {
  $queryRawUnsafe<T = unknown>(query: string, ...values: unknown[]): Promise<T>;
}): SqlExecutor {
  return {
    async query<TRow = Record<string, unknown>>(
      text: string,
      params: readonly unknown[] = [],
    ): Promise<SqlQueryResult<TRow>> {
      const rows = (await tx.$queryRawUnsafe<TRow[]>(text, ...params)) ?? [];
      return { rows, rowCount: rows.length };
    },
  };
}

// Usage inside Prisma transaction:
await prisma.$transaction(async (prismaTx) => {
  const order = await prismaTx.order.create({ data: { id: orderId, status: 'CREATED' } });
  await bus.enqueueInTx(prismaTxToSqlExecutor(prismaTx), {
    destination: 'order.created',
    partitionKey: order.id,
    payload: { orderId: order.id },
  });
});
```

### Drizzle ORM (`node-postgres`)
With `drizzle-orm/node-postgres`, pass `pool` to `postgresOutbox(pool)` for the relay, and use a checked-out `pg.PoolClient` (or `tx.$client` inside `db.transaction` on Drizzle >=0.33) as `SqlExecutor` with zero type casts:

```ts
import { Pool } from 'pg';
import { drizzle } from 'drizzle-orm/node-postgres';

const pool = new Pool({ connectionString: process.env.DATABASE_URL });
const db = drizzle(pool);

await db.transaction(async (tx) => {
  await tx.insert(ordersTable).values({ id: orderId, status: 'CREATED' });
  await bus.enqueueInTx(tx.$client, {
    destination: 'order.created',
    partitionKey: orderId,
    payload: { orderId },
  });
});
```

---

## 2. Redis Idempotency (`ioredis` & `node-redis` v4)

> **Split TTLs**: `createIdempotencyMiddleware` and `createHttpIdempotencyGuard` use a short in-flight lock TTL (`idempotencyLeaseTtlSeconds` / `leaseTtlSeconds`, default `60s`, auto-renewed via `extendLease` when supported) separately from completed record retention (`idempotencyTtlSeconds` / `ttlSeconds`, default `86_400s` / 24h) so a crashed worker releases its lock quickly without losing 24h deduplication.

### `ioredis`
`ioredis` (`new Redis()` / `Cluster`) matches `RedisLikeClient` directly:

```ts
import Redis from 'ioredis';
import { redisIdempotency } from '@txbus/adapter-redis';

const redis = new Redis(process.env.REDIS_URL!);
const idempotency = redisIdempotency(redis, { keyPrefix: 'myapp:idem:' });
```

### `node-redis` v4 (`createClient()`)
Wrap with `adaptNodeRedis`:

```ts
import { createClient } from 'redis';
import { adaptNodeRedis, redisIdempotency } from '@txbus/adapter-redis';

const client = createClient({ url: process.env.REDIS_URL });
await client.connect();

const idempotency = redisIdempotency(adaptNodeRedis(client));
```

---

## 3. Broker Client Bridging

### Kafka (`kafkajs`)
`kafkajs`'s `new Kafka(...)` instance satisfies `KafkaClientLike` directly:

```ts
import { Kafka } from 'kafkajs';
import { kafkaBroker } from '@txbus/adapter-kafka';

const kafka = new Kafka({ clientId: 'orders-svc', brokers: ['localhost:9092'] });
const broker = kafkaBroker({
  client: kafka,
  defaultGroupId: 'orders-workers',
  mode: 'batch',
  defaultConcurrency: 10,
});
```

### AWS SQS & SNS (`@aws-sdk/client-sqs`, `@aws-sdk/client-sns`)
Pass SDK v3 clients through `fromAwsSqsClient` / `fromAwsSnsClient`.

> **Bundler / AWS Lambda Guardrail**: When running in bundled runtimes (esbuild, webpack, Vite, AWS Lambda), **always pass the explicit AWS SDK v3 command constructors** as the second argument so bundlers include them statically and `fromAwsSqsClient` / `fromAwsSnsClient` do not rely on a dynamic `import('@aws-sdk/client-*')` fallback:

```ts
import {
  ChangeMessageVisibilityCommand,
  DeleteMessageCommand,
  ReceiveMessageCommand,
  SendMessageCommand,
  SQSClient,
} from '@aws-sdk/client-sqs';
import { PublishCommand, SNSClient } from '@aws-sdk/client-sns';
import {
  fromAwsSnsClient,
  fromAwsSqsClient,
  sqsBroker,
  SnsFanoutPublisher,
} from '@txbus/adapter-sqs';

const sqs = sqsBroker({
  transport: fromAwsSqsClient(new SQSClient({}), {
    SendMessageCommand,
    ReceiveMessageCommand,
    DeleteMessageCommand,
    ChangeMessageVisibilityCommand,
  }),
  queueUrls: { 'shipping.label': process.env.SHIPPING_QUEUE_URL! },
  // Matches both 'shipping.label.dlq' (from bus.subscribe's default dlqDestination) and 'shipping.label'
  dlqUrls: { 'shipping.label': process.env.SHIPPING_DLQ_URL! },
});

const sns = new SnsFanoutPublisher({
  transport: fromAwsSnsClient(new SNSClient({}), { PublishCommand }),
  topicArns: { 'payment.ok': process.env.PAYMENT_TOPIC_ARN! },
});
```

> **DLQ Routing Behavior**: When subscribing via `bus.subscribe('shipping.label', handler)`, `createRetryAndDlqMiddleware` intercepts `NonRetryableError` and calls `sqs.publishToDlq('shipping.label.dlq', ...)` (which checks both `dlqUrls['shipping.label.dlq']` and `dlqUrls['shipping.label']`). If subscribing directly via `sqs.subscribe(...)` without `dlqUrls`, `NonRetryableError` leaves the message un-deleted so SQS's native `RedrivePolicy` moves it after `maxReceiveCount` receives.

### RabbitMQ (`amqplib`)
Create a `ConfirmChannel` (required for `waitForConfirms()` publisher safety) and pass it directly:

```ts
import amqp from 'amqplib';
import { rabbitmqBroker } from '@txbus/adapter-rabbitmq';

const conn = await amqp.connect(process.env.RABBITMQ_URL!);
const channel = await conn.createConfirmChannel();

const rabbit = rabbitmqBroker({
  channel,
  exchange: 'txbus.events',
  retryDelaysMs: [1000, 5000, 30_000],
});
```

---

## 4. Production Composition-Root Recipes & Custom Adapters

Copy-ready composition roots live in [`recipes/`](../recipes/README.md):
- [`recipes/aws-pragmatic-hybrid.ts`](../recipes/aws-pragmatic-hybrid.ts) — Kafka + SQS + SNS with Postgres Outbox, Redis Idempotency, and VIP/Standard anti-starvation SQS consumption
- [`recipes/rabbitmq-priority-and-dlq.ts`](../recipes/rabbitmq-priority-and-dlq.ts) — Quorum Queues, bounded Priority Queues, Topic/Headers bindings, TTL bounce-back retries, and DLQ replay
- [`recipes/postgres-outbox-money-service.ts`](../recipes/postgres-outbox-money-service.ts) — Two-layer HTTP + consumer money-moving pipeline with >24h external reconciliation
- [`recipes/custom-adapter-template.ts`](../recipes/custom-adapter-template.ts) — Skeleton for custom `MessageBrokerAdapter` and `OutboxStoreAdapter<TTx>` implementations

Start from [`recipes/custom-adapter-template.ts`](../recipes/custom-adapter-template.ts) and validate any custom `OutboxStoreAdapter`, `IdempotencyStore`, or `DeadLetterStore` against the `@txbus/adapter-memory` contract suites inside your Vitest/Node test suite:

```ts
import { describe, it } from 'vitest';
import {
  verifyDeadLetterStoreContract,
  verifyIdempotencyStoreContract,
  verifyOutboxStoreContract,
} from '@txbus/adapter-memory';

describe('Custom Store Contracts', () => {
  it('satisfies OutboxStoreAdapter contract', () =>
    verifyOutboxStoreContract(async () => ({
      outbox: myOutboxStore,
      runInTx: myRunInTx,
      cleanup: myCleanup,
    })));

  it('satisfies IdempotencyStore contract', () =>
    verifyIdempotencyStoreContract(async () => ({
      store: myIdempotencyStore,
      cleanup: myCleanup,
    })));

  it('satisfies DeadLetterStore contract', () =>
    verifyDeadLetterStoreContract(async () => ({
      deadLetters: myDeadLetterStore,
      outbox: myOutboxStore,
      runInTx: myRunInTx,
      cleanup: myCleanup,
    })));
});
```
