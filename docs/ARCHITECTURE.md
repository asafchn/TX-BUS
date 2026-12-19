# Architecture, Hybrid Routing & Scaling Guide

TxBus is designed around **infrastructure-agnostic, workload-fit messaging**: `@txbus/core` has zero database, CDC, or broker dependencies, so you can pair **any transactional datastore** with **one broker or a hybrid mix of brokers** whose durability, ordering, and queuing semantics match each workload.

---

## 0. Infrastructure-Agnostic & Zero-CDC Design

- **Any Database, Zero CDC Required**: `OutboxRelay` uses portable lease-fenced polling (`OutboxStoreAdapter.claimBatch`) rather than database-specific CDC, WAL logical replication slots, or binlog tailing (Debezium). Any datastore with atomic transactions — PostgreSQL, MySQL/MariaDB, SQL Server, SQLite, CockroachDB, MongoDB (multi-document transactions), or DynamoDB (`TransactWriteItems`) — can back `OutboxStoreAdapter<TTx>` and `DeadLetterStore<TTx>`.
- **Single-Broker or Hybrid**: Pass one broker (`brokers: { default: sqs }` or `{ default: kafka }` or `{ default: rabbit }` or a custom adapter) to keep ops minimal, or combine multiple brokers under `RouteResolver` as workloads diversify.
- **Optional Fast-Path Cache**: Redis (`@txbus/adapter-redis`) is strictly an optional latency optimization. `IdempotencyStore` works directly against your primary database or any atomic key-value store.

---

## 1. Full Hybrid vs. Pragmatic Production Hybrid

### Full 3-Broker Hybrid (`Kafka` + `SQS` + `RabbitMQ`)
Ideal when your infrastructure already runs all three or when each workload demands native capabilities:
- **Kafka (`order.created`, `ledger.*`)**: High-throughput event logs, multi-consumer replay, strict per-key partition ordering.
- **AWS SQS (`shipping.label`, `webhook.deliver`)**: Slow/flaky background jobs, long-running workers up to 12h visibility timeout, zero-ops AWS IAM & DLQ redrive.
- **RabbitMQ (`notify.*`, `billing.urgent`)**: Native bounded priority queues (`1..10`), topic wildcard routing (`*`, `#`), and headers matching (`x-match: all | any`).

### Pragmatic Production Hybrid (`Kafka` + `SQS` / `SNS` on AWS)
Many production teams minimize operational surface area by running **Kafka (or MSK) + AWS SQS/SNS** only—avoiding a separate RabbitMQ cluster. In particular, **AWS SNS cannot natively push to RabbitMQ** (SNS only delivers to SQS, Lambda, HTTP/S, etc.), making `Kafka + SQS/SNS` the natural AWS-native hybrid while preserving priority tiers and fan-out:
- **Simulating Priority Queues on SQS**: Use `createPrioritySqsConsumer` (`@txbus/adapter-sqs`) backed by two queues (`vipQueueUrl` and `standardQueueUrl`). Every poll drains the VIP queue first, while `maxConsecutiveVipPolls` (default `4`) guarantees anti-starvation service for standard-tier jobs during nonstop VIP bursts.
- **Simulating Topic/Headers Routing on AWS**: Use `SnsFanoutPublisher` (`@txbus/adapter-sqs`) to publish domain events (e.g., `payment.ok`) with `MessageAttributes` (`event_type`, custom attributes) so SNS subscription filter policies fan out to independent downstream SQS queues.

---

## 2. Broker Capability Matrix & Core Polyfills

Each `MessageBrokerAdapter` declares its native `BrokerCapabilities`. When `strictCapabilities: true` is passed to `createTxBus`, TxBus fails fast with `BrokerCapabilityError` if a destination requires an unsupported native feature (e.g., `priority` or `delayMs > 0` on Kafka). Otherwise, `@txbus/core` polyfills missing reliability features automatically:

| Capability (`BrokerCapabilities`) | `KafkaBrokerAdapter` | `SqsBrokerAdapter` | `RabbitMqBrokerAdapter` | `SnsFanoutPublisher` | `MemoryBrokerAdapter` (`profile`) |
| --- | --- | --- | --- | --- | --- |
| `nativeRetries` | `false` *(polyfilled by `createRetryAndDlqMiddleware`)* | `true` *(VisibilityTimeout + backoff)* | `true` *(Quorum `x-delivery-limit` / TTL retry queues)* | `false` | Matches `sqs` / `rabbitmq` / `kafka` / `custom` |
| `nativeDlq` | `false` *(polyfilled via `publishToDlq`)* | `true` *(DLQ / RedrivePolicy)* | `true` *(DLX + `<queue>.dlq`)* | `false` | Matches profile |
| `priorityQueues` | `false` *(use separate topics or RabbitMQ)* | `false` *(use `createPrioritySqsConsumer`)* | `true` *(bounded `x-max-priority: 1..10`)* | `false` | `true` on `rabbitmq` / `custom` |
| `orderedPartitions` | `true` *(partitioned by `partitionKey ?? id`)* | `false` *(use `.fifo` URL for `MessageGroupId`)* | `false` | `false` | `true` on `kafka` / `custom` |
| `visibilityExtension` | `false` *(uses `heartbeat()`)* | `true` *(`autoExtendVisibility` + `ctx.extendVisibility`)* | `false` | `false` | `true` on `sqs` / `custom` |
| `delayedDelivery` | `false` *(outbox `delayMs` schedules `next_attempt_at`)* | `true` *(`DelaySeconds`, max `900s`; FIFO queues reject per-message delays)* | `true` *(`assertDelayedRetryQueue` TTL bounce)* | `false` | `true` on `sqs` / `rabbitmq` / `custom` |
| `replayable` | `true` *(offset-based retention)* | `false` | `false` | `false` | `true` on `kafka` / `custom` |

### How `delayMs` Works Across Outbox & Brokers
- **Outbox scheduling**: `PostgresOutboxStore` and `MemoryOutboxStore` set `next_attempt_at = createdAt + delayMs` when `delayMs > 0` so `OutboxRelay` does not even claim the row until the delay elapses.
- **No 2x double-delay on RabbitMQ or SQS**: Both `RabbitMqBrokerAdapter` and `SqsBrokerAdapter` compute the **remaining** delay (`Math.max(0, Math.trunc(createdAt.getTime() + delayMs - Date.now()))`). If the outbox already held the message for the full `delayMs`, remaining delay is `0` and the broker publishes immediately instead of delaying a second time; if `strictCapabilities: true`, `createTxBus` checks `delayedDelivery: true` on `enqueueInTx` / `enqueueBatchInTx`.
- **SQS FIFO restriction**: `SqsBrokerAdapter` enforces AWS's rule that `.fifo` queues do not support per-message `DelaySeconds`, throwing `BrokerCapabilityError` when `remainingDelayMs > 0` targets a `.fifo` URL (once an outbox-scheduled `delayMs` has elapsed so `remainingDelayMs === 0`, `.fifo` publishing succeeds cleanly; standard queues support direct `DelaySeconds` up to `900s`).

---

## 3. Scaling Guide & Operational Limits

### Horizontal `OutboxRelay` Pods
- Run multiple `OutboxRelay` instances across pods; each instance gets a unique `workerId` (`relay-${randomUUID()}` by default).
- `OutboxStoreAdapter.claimBatch()` enforces atomic disjoint claiming per database — for example, `FOR UPDATE SKIP LOCKED` inside `UPDATE ... RETURNING *` on PostgreSQL (or MySQL 8+), atomic `findOneAndUpdate` on MongoDB, or conditional lease updates on DynamoDB — with **zero CDC infrastructure** required.
- Tune `batchSize` (default `50`), `pollIntervalMs` (default `500`), `leaseDurationMs` (default `30_000`), and `publishConcurrency` (default `1`). When `publishConcurrency > 1`, `OutboxRelay` preserves FIFO ordering per non-empty `partitionKey` lane and releases remaining lane leases if an earlier message fails. Keep `leaseDurationMs` comfortably above worst-case broker publish latency.

### Kafka Partitions, Concurrency & Rebalance Storms
- **Throughput ceiling**: Max parallel consumer pods in a `consumerGroup` equals the topic's **partition count**. Over-provisioning pods beyond the partition count leaves extra pods idle; under-partitioning caps concurrency.
- **Per-key ordering**: `KafkaBrokerAdapter` sets producer `key: msg.partitionKey ?? msg.id`. Events sharing a `partitionKey` (e.g., `orderId`) land on the same partition; enable `preserveKeyOrder: true` when `concurrency > 1` to serialize callbacks per key within a batch.
- **Rebalance storms**: Long-running `eachBatch` handlers exceeding Kafka's `sessionTimeout` trigger consumer group rebalances and duplicate deliveries. `KafkaBrokerAdapter` runs a periodic `heartbeatIntervalMs` timer (default `3000ms`) during `Promise.all` (and inside `eachMessageManualCommit` and `createRetryAndDlqMiddleware` retry backoff) and exposes `ctx.heartbeat` to handlers.

### AWS SQS Competing Workers & 12-Hour Visibility Cap
- SQS supports arbitrary horizontal competing workers with long polling (`waitTimeSeconds` up to `20s`, `maxNumberOfMessages` up to `10`).
- `SqsBrokerAdapter` enables `autoExtendVisibility` by default, calling `changeMessageVisibility` every `floor(visibilityTimeoutSeconds * 500)ms` (halfway through the lease) up to AWS's hard **`43,200s` (12-hour)** cap (`SQS_MAX_VISIBILITY_SECONDS`).
- `.fifo` queue URLs automatically receive `MessageGroupId: msg.partitionKey ?? 'default'` and `MessageDeduplicationId: msg.idempotencyKey || msg.id` (and `publishBatch` preserves per-`MessageGroupId` ordering).

### RabbitMQ Quorum vs. Classic Priority Queues, Prefetch & Exchange Isolation
- **Quorum Queues by default**: `assertQuorumQueueTopology()` sets `'x-queue-type': 'quorum'` and `'x-delivery-limit': 3` (`DEFAULT_DELIVERY_LIMIT`), providing Raft-replicated durability and automatic dead-lettering to `<queue>.dlx` -> `<queue>.dlq`.
- **Classic Priority Queue tradeoffs**: Priority queues (`x-max-priority: 1..10` via `assertPriorityQueueTopology`) are **Classic queues** in RabbitMQ, carrying four operational tradeoffs:
  1. **No Raft replication** and **no native `x-delivery-limit`**—which is why `RabbitMqBrokerAdapter` automatically enables bounded TTL bounce-back retries (`[1000, 5000, 30_000]`) on priority queues unless `retryDelaysMs` is overridden.
  2. **RAM-to-disk high-watermark publisher blocking**: Deep unconsumed queues trigger RabbitMQ memory alarms and block publishers across the node during consumer outages.
  3. **Low-priority starvation**: Nonstop priority-10 bursts can starve priority-1 messages indefinitely.
  4. **Head-of-line prefetch blocking**: High prefetch buffers low-priority messages inside a worker's memory ahead of incoming VIP messages, so `RabbitMqBrokerAdapter` defaults to `DEFAULT_RABBITMQ_PRIORITY_PREFETCH = 1` (and `DEFAULT_RABBITMQ_PREFETCH = 5` for standard queues).
- **`headersMatch` exchange isolation**: When `opts.headersMatch` is configured on a broker whose main `exchangeType` is not `'headers'` (e.g., `'topic'`), `RabbitMqBrokerAdapter` binds the headers rule to a dedicated `headersExchange` (`${exchange}.headers` by default) so asserting a `headers` exchange never throws `406 PRECONDITION_FAILED` against the topic exchange.
- **No Long-Term Queue Retention**: Do not treat RabbitMQ queues as replayable logs; keep queues shallow and archive failures in `txbus_dead_letters`.

> **Note on Postgres CDC vs Polling**: For why TxBus uses `OutboxRelay` polling instead of Debezium WAL logical replication slots (disk-bloat risk during connector outages), see [`docs/CRASH_WINDOWS.md`](./CRASH_WINDOWS.md#7-postgres-cdc-debezium-wal-replication-slot-disk-bloat-gap).

---

## 4. Routing Patterns (`RouteResolver` & RabbitMQ Topic/Headers Bindings)

`RouteResolver` (`packages/core/src/routing.ts`) resolves destinations deterministically in specificity order:
1. Exact literal match (`order.created`)
2. Highest literal segment count (`orders.us.*` beats `orders.*`)
3. Fewer `#` multi-segment wildcards (`orders.*` beats `orders.#`)
4. More `*` single-segment wildcards
5. `defaultBroker`

### 10 Real-World Routing Patterns

| # | Pattern / Topology | Config / API | Use Case |
| --- | --- | --- | --- |
| 1 | Exact event stream route | `routes: { 'order.created': 'kafka' }` | Partitioned domain event log |
| 2 | Multi-segment subtree wildcard | `routes: { 'notify.#': 'rabbit' }` | Route `notify.email`, `notify.sms.eu` to RabbitMQ |
| 3 | Single-segment tenant/region override | `routes: { 'orders.vip.*': 'rabbit', 'orders.#': 'kafka' }` | Escalate VIP orders to priority queue while streaming others |
| 4 | Catch-all background fallback | `defaultBroker: 'sqs'` | Route unmapped background tasks to SQS |
| 5 | RabbitMQ Topic wildcard binding | `opts: { routingKeys: ['order.*', 'payment.failed'] }` | Subscribe one queue to multiple topic events |
| 6 | RabbitMQ Headers (`all`) binding | `opts: { headersMatch: { match: 'all', headers: { region: 'eu', tier: 'vip' } } }` | Compliance/tenant-isolated workers (auto-bound on `${exchange}.headers`) |
| 7 | RabbitMQ Headers (`any`) binding | `opts: { headersMatch: { match: 'any', headers: { channel: 'sms', fallback: 'push' } } }` | Multi-channel notification fallback worker |
| 8 | Dynamic priority assignment | `rabbitmqBroker({ channel, priorityResolver })` | Compute AMQP `priority` (`1..10`) from payload/headers at publish time |
| 9 | SNS filter-policy fan-out | `SnsFanoutPublisher` (`event_type` + `MessageAttributes`) | Fan out `payment.ok` to billing, analytics, and fulfillment SQS queues |
| 10 | VIP/Standard SQS tiering | `createPrioritySqsConsumer({ vipQueueUrl, standardQueueUrl, maxConsecutiveVipPolls: 4 })` | Prioritized SQS processing without RabbitMQ |
