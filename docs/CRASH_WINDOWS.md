# Crash Windows & Reliability Proofs

This document details every failure window addressed by **TxBus**, why naive implementations lose money or messages, and the exact invariant each TxBus component enforces.

---

## 1. The Dual-Write Problem & Transactional Outbox

### Why Dual-Writes Fail
Publishing directly to Kafka, SQS, or RabbitMQ inside or right after a database transaction introduces two unfixable crash windows:
- **DB commit then broker publish**: If the pod crashes (`SIGKILL`, OOM, network partition) after `COMMIT` and before `broker.publish()`, the domain state changed permanently while downstream services never hear about it.
- **Broker publish then DB commit**: If `COMMIT` fails or rolls back after `broker.publish()`, downstream consumers process a phantom event that never existed in the database.

### Why Naive `SELECT ... FOR UPDATE SKIP LOCKED` Outside a Tx Is Unsafe
A common anti-pattern in outbox workers is running `SELECT ... FOR UPDATE SKIP LOCKED` on a pooled connection without holding an open transaction or setting a lease column, then publishing to the broker, then issuing `UPDATE ... SET published_at = NOW()`. As soon as the `SELECT` statement ends in autocommit mode, Postgres releases the row locks—allowing a second relay pod to immediately claim and double-publish the exact same rows while the first pod is still talking to the broker. Conversely, holding a single DB transaction open across slow network calls to a broker holds locks and MVCC snapshots open across network stalls.

### TxBus Solution: Atomic Single-Statement Lease Claim
1. Application code persists domain rows and calls `bus.enqueueInTx(tx, event)` (or `outbox.insertInTx(tx, msg)`) inside the **same** database transaction (`withPostgresTransaction`). If the transaction rolls back, zero outbox rows become visible.
2. `PostgresOutboxStore.claimBatch()` acquires an owner-fenced lease in one atomic SQL statement:

```sql
UPDATE public.txbus_outbox
SET locked_by = $1,
    locked_until = NOW() + ($2::bigint * INTERVAL '1 millisecond')
WHERE id IN (
  SELECT id FROM public.txbus_outbox
  WHERE published_at IS NULL
    AND dead_lettered_at IS NULL
    AND (next_attempt_at IS NULL OR next_attempt_at <= NOW())
    AND (locked_until IS NULL OR locked_until < NOW())
  ORDER BY created_at ASC
  LIMIT $3
  FOR UPDATE SKIP LOCKED
)
RETURNING *
```

3. Every subsequent transition (`markPublished`, `markFailed`, `moveToDeadLetter`, `releaseLease`) requires `WHERE id = $1 AND locked_by = $2`. If Worker A pauses during a long GC pause, its lease expires (`locked_until < NOW()`), Worker B reclaims the row (`locked_by = 'worker-b'`), and stale Worker A's late `markPublished(id, 'worker-a')` matches 0 rows and cannot corrupt Worker B's state.

---

## 2. Outbox Relay Crash Between Broker Confirm and `markPublished`

### The Crash Window
In `OutboxRelay.processMessage()`:
1. `await broker.publish(msg)` succeeds—and in `RabbitMqBrokerAdapter`, `await this.channel.waitForConfirms()` guarantees the broker durably persisted the message (`persistent: true`). Similarly, Kafka `producer.send()` and SQS `sendMessage()` confirm receipt.
2. **Crash here (`onAfterPublishBeforeMark`)** before `await outbox.markPublished(msg.id, workerId)` runs.

### Recovery Behavior
- Because `published_at` is still `NULL`, the row remains eligible once `locked_until` expires.
- Another `OutboxRelay` worker reclaims the row and re-publishes the message with the **same `id` and `idempotencyKey`**.
- Note: If `markPublished` itself throws a transient DB error after `publishedToBroker = true`, `OutboxRelay` **never dead-letters** the already-confirmed message; it logs a warning and lets the lease expire for at-least-once recovery.
- Result: **At-least-once delivery** from Outbox to Broker, converted to **effectively-once side effects** by downstream `IdempotencyStore` / `executeMoneyMovement`.

---

## 3. Kafka Concurrent Batch High-Water-Mark Bug & Manual `offset + 1`

### Why `autoCommit: true` and `eachMessageManualCommit` Have Tradeoffs
- **`autoCommit: true` (KafkaJS default)**: Commits offsets periodically (~5s window). A pod crash within that window replays up to 5 seconds of already-processed messages (wide duplicate storm), while async/backgrounded work can lose messages if an offset commits before work finishes.
- **`eachMessageManualCommit`**: Calls `consumer.commitOffsets([{ topic, partition, offset: (BigInt(payload.message.offset) + 1n).toString() }])` strictly after `handler` finishes. Safe, but incurs one synchronous Kafka broker commit round-trip per message (lower throughput) and must commit `offset + 1` (Kafka stores the *next* offset to read, so committing `offset` would re-read the same message forever).

### The Classic `eachBatch` High-Water-Mark Bug
In `kafkajs` `eachBatch` mode, calling `resolveOffset(kafkaMsg.offset)` inside concurrent per-message callbacks (`Promise.all`) is catastrophic:
- Suppose a batch contains offsets `100..109` running with `concurrency: 10`.
- Offset `109` finishes first in 2ms and calls `resolveOffset('109')`.
- Offset `100` is still querying Postgres and crashes (`SIGKILL`) at 15ms.
- Kafka's consumer group high-water mark has already advanced to `109`—on restart, offsets `100..108` are **silently skipped forever**.

### TxBus Solution (`KafkaBrokerAdapter`)
- **`batch` mode (default)**: Sets `autoCommit: false` and `eachBatchAutoResolve: false`. `Promise.all` runs all messages through a bounded concurrency limiter (or sequential key lanes when `preserveKeyOrder: true`) while a background interval (`heartbeatIntervalMs`, default `3000ms`) pulses `payload.heartbeat()` so slow batches do not trigger a rebalance storm. Strictly **after** `Promise.all` settles without throwing (and `payload.isRunning() && !payload.isStale()`), it resolves and commits the batch tail:
  ```ts
  const lastOffset = payload.batch.lastOffset();
  if (lastOffset !== null) {
    payload.resolveOffset(lastOffset);
    await payload.commitOffsetsIfNecessary();
    await payload.heartbeat();
  }
  ```

---

## 4. Hard Pod Crash (`SIGKILL`/OOM) vs Application Exception

A `try / catch` block **never executes** on `SIGKILL`, OOM kill, or node power loss. TxBus relies on broker protocol invariants for hard crashes and explicit error classes (`RetryableError` vs `NonRetryableError`) for application exceptions.

Notice the distinction between **`bus.subscribe()`** (which wraps handlers in `createRetryAndDlqMiddleware` and routes `NonRetryableError` / exhausted retries via `broker.publishToDlq`) and **direct adapter `subscribe()`**:

| Scenario | RabbitMQ (`RabbitMqBrokerAdapter`) | Kafka (`KafkaBrokerAdapter`) | AWS SQS (`SqsBrokerAdapter`) |
| --- | --- | --- | --- |
| **Hard Pod Crash (`SIGKILL` / OOM)** | AMQP TCP connection closes without `ack`; broker immediately requeues unacked messages to healthy consumers (`redelivered: true`, `x-delivery-count` increments on Quorum Queues). *(Classic Priority Queues lack `x-delivery-limit` on hard crashes; in JS exception `catch` paths when no retry delays are configured, already-`redelivered` priority messages are `nack(false, false)` to DLX to avoid infinite loops, while plain `classic` queues safely requeue.)* | `autoCommit: false` + `eachBatchAutoResolve: false`; offset is never committed. **Poison-pill gap**: unlike SQS (`maxReceiveCount`) and RabbitMQ Quorum (`x-delivery-limit`), Kafka has no native crash counter or broker-side DLQ—if an OOM/`SIGKILL` poison pill kills the pod before JS `catch` runs, it crash-loops on redelivery until manual offset/intervention or external attempt tracking. | `deleteMessage` never ran; once `VisibilityTimeout` expires (or heartbeat stops extending), SQS makes the message visible to another worker (`ApproximateReceiveCount` increments until SQS `RedrivePolicy` moves it to the DLQ). |
| **Thrown `RetryableError` or unknown `Error`** | If `retryDelaysMs` is configured (or on **Priority Queues**, which auto-enable bounded TTL bounce-back delays `[1000, 5000, 30_000]`), publishes to `<queue>.retry.<delayMs>` with `x-txbus-retry-count`, awaits `waitForConfirms()`, then `ack`s original. Otherwise calls `nack(msg, false, true)` until Quorum `x-delivery-limit` routes to DLX. | `createRetryAndDlqMiddleware` retries in-process with equal-jitter exponential backoff (pulsing `ctx.heartbeat()` and aborting cleanly on shutdown). Once `maxRetries` is reached, wraps in `PoisonMessageError`, calls `publishToDlq`, and returns cleanly so the batch offset commits past the poison message. | **Never deletes** the message; calls `changeMessageVisibility` with exponential backoff (`baseBackoffSeconds`..`maxBackoffSeconds`) or `err.retryAfterMs`. |
| **Thrown `NonRetryableError`** | Via `bus.subscribe()`: `createRetryAndDlqMiddleware` calls `publishToDlq(dlqDestination, ...)` before returning cleanly (`ack`). Direct adapter `subscribe()`: immediately calls `nack(msg, false, false)` -> routed to DLX/DLQ without wasting retries. | `createRetryAndDlqMiddleware` skips retries, calls `publishToDlq` to `${topic}.dlq`, and resolves cleanly so the partition never stalls. | Via `bus.subscribe()`: `createRetryAndDlqMiddleware` calls `publishToDlq` (matching `'topic.dlq'` or `'topic'` in `dlqUrls`). Direct adapter `subscribe()`: if `dlqUrls` resolves a URL for `dlqDestination`/`topic`, sends to DLQ and calls `deleteMessage`; otherwise leaves un-deleted for SQS `RedrivePolicy`. |

> Note: `isRetryableError(err)` returns `false` **only** for `NonRetryableError` and `PoisonMessageError`. Any unexpected `TypeError`, network timeout, or 5xx error defaults to retryable so transient bugs never silently discard messages.

---

## 5. Money-Moving Crash Window & the 24-Hour Idempotency Cache Caveat

### Crash After External Charge Before Local DB Commit
Consider charging a customer via Stripe (or initiating a bank payout):
1. Worker calls `stripe.charges.create(..., { idempotencyKey: 'charge-order-123' })`. Stripe succeeds and settles funds.
2. **Pod crashes (`SIGKILL`)** before `commitInTransaction` inserts the `payments` row and enqueues `shipping.label` in `txbus_outbox`.
3. Broker redelivers `order.created`.

Without a local ledger check + deterministic key:
- Generating a random UUID per attempt (`randomUUID()`) would double-charge the customer.
- Relying *only* on `RedisIdempotencyStore` without checking the local DB ledger fails if Redis evicted or expired the key, or if the crash occurred between `executeExternalEffect` and `store.complete()`.

### The 24-Hour Idempotency Cache Caveat (Stale DLQ Replays)
External payment providers (such as Stripe) expire idempotency key caches after **24 hours**.
If an order failed into a Dead-Letter Queue on Friday and an operator replays it on Monday (>24h later):
- Stripe's idempotency cache for `charge-order-123` has **already expired**.
- **Timestamp pitfall**: Using bare broker delivery `msg.timestamp` fails on DLQ replay because the replayed message's broker timestamp is *now* (Monday), making it look <1s old!
- Sending `stripe.charges.create(..., { idempotencyKey: 'charge-order-123' })` blindly after 24h **creates a second charge**.

### TxBus Solution: `executeMoneyMovement`
Always pass `headers: msg.headers` AND the **original domain/order creation timestamp** (e.g., `new Date(order.createdAt)` or `x-txbus-original-occurred-at`, never bare broker delivery `msg.timestamp`) into `executeMoneyMovement` (`packages/core/src/money-movement.ts`):

1. **Local ledger short-circuit**: Calls `findExistingLocalRecord()`. If the payment already exists locally, returns `{ status: 'ALREADY_COMMITTED', local }` without touching the external provider.
2. **Fail-safe provider reconciliation**:
   - `buildOutboxMessage` automatically stamps `x-txbus-original-occurred-at` (`occurredAt ?? createdAt`), and `PostgresDeadLetterStore.replayInTx` preserves it (falling back to `record.createdAt`) and adds `x-txbus-replayed-from`.
   - `executeMoneyMovement` computes age from `messageAgeMs`, `headers['x-txbus-original-occurred-at']`, or `messageTimestamp` against a conservative **23-hour** window (`DEFAULT_EXTERNAL_IDEMPOTENCY_WINDOW_MS = 23 * 60 * 60 * 1000`, accounting for clock skew against 24h provider caches).
   - If `reconcileExternalProvider` is configured and age is `>= 23h`, unknown/`NaN`, OR `headers['x-txbus-replayed-from']` is present, it queries the provider **first**. (For Stripe, store `orderId` in charge/PaymentIntent `metadata` and search via `stripe.charges.search({ query: "metadata['orderId']:'...'" })`, because Stripe does not offer search-by-`idempotencyKey`.)
3. **Deterministic execution**: If reconciliation found nothing, calls `executeExternalEffect(externalIdempotencyKey)` using a business-derived key (`charge-order-${orderId}`).
4. **Atomic local commit + downstream outbox**: Calls `commitInTransaction(externalResult)` to persist the ledger row and `enqueueInTx` downstream events atomically (and re-checks `findExistingLocalRecord()` if a concurrent unique-constraint race occurs).

---

## 6. DLQ Remediation & Replay Dual-Write Analysis

When replaying a failed message from `txbus_dead_letters`, why not publish directly to the broker?
- **Publish-first, then `UPDATE txbus_dead_letters SET status = 'REPLAYED'`**: A crash between publish and DB update leaves the DLQ record `PENDING_REVIEW`, causing operators or cron jobs to replay it a second time.
- **`UPDATE` first, then publish**: A crash between `UPDATE` and publish marks the record `REPLAYED` while the message never reaches the broker—**silent permanent data loss**.

### TxBus Solution: `DlqRemediationWorker` + `ReplayController`
1. `DlqRemediationWorker` consumes the broker's DLQ topic, extracts diagnostic headers (`x-txbus-original-destination`, `x-txbus-dlq-reason`, `x-txbus-death-count`), calls `deadLetters.record(entry)` idempotently (`ON CONFLICT (id) DO NOTHING`), fires `onAlert`, and **only then** allows the broker to ack/commit the DLQ message.
2. `ReplayController.replayOne()` / `replayBatch()` executes `deadLetters.replayInTx(tx, deadLetterId, outbox, opts)` inside `runInTx`:
   - Atomically claims the dead-letter row in `PostgresDeadLetterStore` with a single conditional update:
     ```sql
     UPDATE public.txbus_dead_letters
     SET status = 'REPLAYED',
         replayed_at = NOW()
     WHERE id = $1
       AND status = 'PENDING_REVIEW'
     RETURNING *
     ```
   - Throws `DeadLetterReplayError` if 0 rows match (preventing double-replay or replaying discarded records).
   - Preserves the original `idempotency_key` and `x-txbus-original-occurred-at`, strips stale DLQ headers via `stripDeadLetterHeaders()`, stamps `x-txbus-replayed-from`, and inserts a fresh event into `txbus_outbox` (`outbox.insertInTx`) in the **same transaction**.
   - `OutboxRelay` then reliably delivers the replayed event to the target broker.

---

## 7. Postgres CDC (Debezium WAL) Replication Slot Disk-Bloat Gap

When teams replace polling `OutboxRelay` with Change Data Capture (e.g., Debezium reading PostgreSQL WAL logical replication slots), a silent operational hazard appears:
- If the Debezium connector or Kafka cluster goes down for hours, PostgreSQL **retains every WAL segment** needed by that replication slot so the consumer won't miss changes.
- Unmonitored replication slots routinely fill primary database disks to 100%, crashing PostgreSQL and halting all writes across the entire product.
- Even with CDC, you still need consumer-side idempotency, DLQ remediation, and transactional replay.

For most Node.js workloads, TxBus's `PostgresOutboxStore` (`FOR UPDATE SKIP LOCKED` + partial index `WHERE published_at IS NULL AND dead_lettered_at IS NULL`) provides single-digit millisecond polling with zero WAL slot bloat risk and trivial horizontal scaling.
