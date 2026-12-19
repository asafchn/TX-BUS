# `txbus` Integration Recipes

Copy-paste, clone-and-adjust composition roots for production Node.js / TypeScript services.
Every recipe compiles strictly against `@txbus/*` (`strict: true`, `noUncheckedIndexedAccess: true`) using structural client interfaces—so you can drop a file into your repo, inject your existing `pg`, `ioredis`, `kafkajs`, `@aws-sdk/client-sqs`, `@aws-sdk/client-sns`, or `amqplib` instances, and ship without boilerplate.

## Catalog

| Recipe | Architecture | Key Patterns Covered |
| --- | --- | --- |
| [`aws-pragmatic-hybrid.ts`](./aws-pragmatic-hybrid.ts) | **Kafka + SQS + SNS** with Postgres Outbox & Redis Idempotency | Destination-based multi-broker routing (`order.created` → Kafka w/ `partitionKey`, post-payment `shipping.label` → SQS w/ `autoExtendVisibility`, `notify.vip.#`/`notify.standard.#` → `createPrioritySqsConsumer` w/ `vipWaitTimeSeconds: 0` & `maxConsecutiveVipPolls: 4`, `payment.ok` → `SnsFanoutPublisher` w/ `RawMessageDelivery: true` guidance). |
| [`rabbitmq-priority-and-dlq.ts`](./rabbitmq-priority-and-dlq.ts) | **RabbitMQ** Quorum + Priority + Topic/Headers + DLQ Replay | Isolated publisher vs. consumer channels, Quorum Queues (`x-delivery-limit: 3`), bounded Priority Queues (`x-max-priority: 10`, `prefetch: 1`) with `createPriorityResolver`, Topic (`notify.*.sms`, `notify.vip.#`, `auth.otp`, `marketing.digest`, `payment.*.*`) & Headers (`x-match: 'all'`) routing, TTL bounce-back delayed retries, `DlqRemediationWorker` (`topologyMode: 'classic'`) → Postgres + Slack, and transactional `ReplayController`. |
| [`postgres-outbox-money-service.ts`](./postgres-outbox-money-service.ts) | **Two-Layer Money-Moving Service** | **Layer 1**: `createHttpIdempotencyGuard` (`leaseTtlSeconds: 30`) + DB `ON CONFLICT (idempotency_key) DO NOTHING RETURNING *` (`orders` + `txbus_outbox` without dual-write). **Layer 2**: `executeMoneyMovement` with deterministic `charge-order-${orderId}`, local `payments` lookup, 23h/`x-txbus-replayed-from` `reconcileExternalProvider`, `ON CONFLICT ... RETURNING id` skipping duplicate `payment.ok`, `idempotencyLeaseTtlSeconds: 60`, and strict ack-last. |
| [`custom-adapter-template.ts`](./custom-adapter-template.ts) | **Custom Broker / DB Skeleton** | Skeleton for implementing `MessageBrokerAdapter` (e.g., NATS JetStream, BullMQ, Google Pub/Sub) with honest `BrokerCapabilities` (so `@txbus/core` polyfills missing retries/DLQ), safe JSON parsing, full header/timestamp propagation, in-flight drain on `stop()`, and owner-fenced `OutboxStoreAdapter<TTx>` (e.g., MySQL, Prisma, Drizzle). |

## How to Use a Recipe

1. **Copy the file** into your service (e.g. `src/messaging/`).
2. **Apply Postgres DDL once** using `TXBUS_POSTGRES_MIGRATION_SQL` (or `getPostgresMigrationSql('your_schema')`) from `@txbus/adapter-postgres`.
3. **Pass your real clients** into the exported factory (e.g. `createAwsHybridBus(...)`, `createRabbitMqBus(...)`, or `createMoneyService(...)`).
4. **Typecheck & run the recipe tests**:
   ```bash
   npx tsc --noEmit -p recipes/tsconfig.json
   npx vitest run recipes/test/recipes.test.ts
   ```
