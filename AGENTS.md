# AGENTS.md

TxBus provides clone-or-install transactional messaging building blocks for Node.js & TypeScript (`ESM` / `NodeNext`, `strict: true`, `noUncheckedIndexedAccess: true`, `verbatimModuleSyntax: true`).

## Commands (TxBus Monorepo)

```bash
npm install
npm run typecheck
npm run build
npm test
npm run demo
npm run live-demo
npm run live-demo:down
```

*(In a host repository, run the host's own typecheck, build, and test commands alongside the TxBus contract suites.)*

## Non-Negotiable Reliability Invariants

- **Transactional outbox**: Persist domain mutations and outbox events inside the same DB transaction via `bus.enqueueInTx(tx, event)` or `bus.enqueueBatchInTx(tx, events)`.
- **Ack-last**: Acknowledge, delete, or commit broker offsets strictly AFTER side effects, DB commits, and `IdempotencyStore.complete` finish.
- **Kafka batch safety**: In `KafkaBrokerAdapter` (`batch` mode), wait for `Promise.all` across all concurrent callbacks to settle before calling `resolveOffset(batch.lastOffset())`; in `eachMessageManualCommit` mode, commit `BigInt(offset) + 1n` only after `handler` resolves.
- **Lease-fenced ownership & split TTLs**: Gate outbox transitions (`markPublished`, `markFailed`, `moveToDeadLetter`, `releaseLease`) on `workerId`, gate idempotency mutations (`complete`, `release`, `extendLease`) on `fenceToken`, and separate short in-flight leases (`idempotencyLeaseTtlSeconds` / `leaseTtlSeconds`, default `60s`) from completed retention (`idempotencyTtlSeconds` / `ttlSeconds`, default `86_400s`).
- **Deterministic key + reconcile >24h**: Execute financial side effects via `executeMoneyMovement` with a deterministic `externalIdempotencyKey` (`charge-order-${orderId}`), local ledger lookup (`findExistingLocalRecord`), `headers: msg.headers`, original domain creation timestamp (`order.createdAt` or `x-txbus-original-occurred-at`, never bare broker delivery `msg.timestamp`), and `reconcileExternalProvider` (conservative 23h window + forced reconciliation when `x-txbus-replayed-from` is present).
- **Outbox replay**: Replay dead-lettered messages exclusively via `ReplayController` / `deadLetters.replayInTx(tx, deadLetterId, outbox)` inside a DB transaction so `REPLAYED` status and outbox re-enqueue commit atomically.
- **Explicit failure classification**: Throw `NonRetryableError` for permanent failures (4xx, validation, bad payload) to route straight to DLQ; throw `RetryableError` (or standard `Error`) for transient failures.

## Clone-and-Fit Integration Steps

1. **Select broker(s)**: Evaluate workload requirements via `recommendBroker(req)` or `docs/ARCHITECTURE.md`.
   *Done when every destination route (`routes` / `defaultBroker`) maps to an explicit broker.*
2. **Choose building blocks**: Install `@txbus/core` + required `@txbus/adapter-*` packages, or vendor `packages/core/src/` into `src/lib/txbus/core/` and selected adapters into `src/lib/txbus/<adapter>/` (rewriting `@txbus/core` imports to `../core/index.js` and preserving `.js` relative ESM imports).
   *Done when chosen modules compile under the host's `tsconfig.json` with `verbatimModuleSyntax: true`.*
3. **Provision storage & bridge structural clients (DB-agnostic, zero CDC)**: TxBus does not require PostgreSQL or CDC/WAL replication (`OutboxRelay` uses portable lease-fenced polling). Either use the built-in adapters (`@txbus/adapter-postgres` + `packages/adapter-postgres/sql/001_txbus_schema.sql`, optional `@txbus/adapter-redis`) OR implement `OutboxStoreAdapter<TTx>`, `IdempotencyStore`, and `DeadLetterStore<TTx>` for the host's database (MySQL, MongoDB, DynamoDB, SQLite, etc.) starting from `recipes/custom-adapter-template.ts`. Bridge only the broker client(s) the host uses (`KafkaClientLike`, `fromAwsSqsClient` / `fromAwsSnsClient` with explicit SDK v3 command constructors in bundled/Lambda runtimes, `AmqpConfirmChannelLike`, or custom `MessageBrokerAdapter`).
   *Done when storage schema/adapters are provisioned and zero `any` types appear at adapter boundaries.*
4. **Wire composition root**: Instantiate `createTxBus({ outbox, brokers, routes, idempotency, deadLetters })`, `bus.createRelay(...)`, `bus.subscribe(...)`, `bus.createDlqRemediationWorker(...)`, and `bus.createReplayController(...)` following `recipes/` and `docs/INTEGRATION_RECIPES.md`.
   *Done when publish, relay, consume, and DLQ replay paths are wired end-to-end.*
5. **Prove crash safety**: Run `verifyOutboxStoreContract`, `verifyIdempotencyStoreContract`, and `verifyDeadLetterStoreContract` against custom/bridged stores, then run the host repo's typecheck and test suite.
   *Done when every contract assertion, unit test, and typecheck passes green.*

## Context Pointers

- **Crash windows**, dual-write proofs, Stripe >24h replay, Kafka crash-loop & `autoCommit` tradeoffs, `SIGKILL` vs thrown exception, or CDC WAL bloat -> `docs/CRASH_WINDOWS.md`
- **Broker selection**, Pragmatic Hybrid (`Kafka + SQS/SNS`), Quorum vs Classic Priority Queue tradeoffs, scaling limits, or routing patterns -> `docs/ARCHITECTURE.md`
- **Vendoring & client bridging** (Prisma, Drizzle, `pg`, `ioredis`, `node-redis`, AWS SDK v3 / Lambda bundlers, `kafkajs`, `amqplib`) or custom adapters -> `docs/INTEGRATION_RECIPES.md` and `recipes/`
- **In-memory e-commerce money flow** (crash simulation + ledger audit) -> `examples/ecommerce-money-flow/src/index.ts`
- **Live Docker multi-broker demo** (Postgres, Redis, Redpanda, LocalStack, RabbitMQ + interactive UI) -> `live-demo/README.md` (`npm run live-demo`)
