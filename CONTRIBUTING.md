# Contributing to TxBus

Thank you for contributing to **TxBus**. Every change in this repository must uphold crash-safety, zero silent data loss, and minimal dependency footprint.

## Development Setup

Requirements: **Node.js >= 20** (tested on Node 20 and 22 in CI) and **npm**.

```bash
npm install
npm run typecheck
npm run build
npm test
npm run demo
```

To run the full multi-container live demo (requires Docker):

```bash
npm run live-demo
# Tear down containers & volumes:
npm run live-demo:down
```

## Engineering & Safety Standards

1. **Zero silent data loss / dual-write bugs**:
   - Never recommend or implement publishing to a broker inside a DB transaction without the outbox.
   - Always acknowledge, delete, or commit offsets strictly **after** side effects, DB commits, and idempotency completion succeed.
   - Never call Kafka `resolveOffset()` inside concurrent per-message callbacks (`Promise.all`).
   - Use owner-fenced leases (`workerId` / `fenceToken`) on every outbox claim/completion and idempotency lock mutation, and keep short in-flight lease TTLs (`idempotencyLeaseTtlSeconds` / `leaseTtlSeconds`, default `60s`) separate from completed retention TTLs (`idempotencyTtlSeconds` / `ttlSeconds`, default `86_400s`).
2. **Strict TypeScript & ESM**:
   - Repo compiles with `strict: true`, `noUncheckedIndexedAccess: true`, and `verbatimModuleSyntax: true`.
   - Use explicit `import type` for type-only imports, explicit return types on all public APIs, and zero `any` in public interfaces.
   - Use `.js` extensions on all relative imports (e.g. `import { foo } from './foo.js'`) for `NodeNext` ESM compatibility.
3. **Structural Client Interfaces (Zero Runtime Lock-In)**:
   - Keep external DB and broker SDKs (`pg`, `ioredis`, `kafkajs`, `amqplib`, `@aws-sdk/client-sqs`, `@aws-sdk/client-sns`) out of runtime `dependencies`—define structural TypeScript interfaces (`*Like` / `Transport`) so tests run with zero external infrastructure and users never hit SDK version conflicts.

## Adding a New Adapter

1. Start from [`recipes/custom-adapter-template.ts`](recipes/custom-adapter-template.ts) (or inspect existing adapters in `packages/adapter-*`).
2. Implement the exact contract from [`@txbus/core`](packages/core/src/types.ts):
   - `MessageBrokerAdapter` (with accurate `BrokerCapabilities`), or
   - `OutboxStoreAdapter<TTx>`, `IdempotencyStore`, `DeadLetterStore<TTx>`.
3. Validate store implementations using the contract suites in `@txbus/adapter-memory`:
   - `verifyOutboxStoreContract`
   - `verifyIdempotencyStoreContract`
   - `verifyDeadLetterStoreContract`
4. Add unit tests under `packages/<your-package>/test/*.test.ts` covering happy paths, concurrency/fencing, and crash-window recovery.

## Pull Request Checklist

- [ ] `npm run typecheck` passes with zero errors (`verbatimModuleSyntax: true` included).
- [ ] `npm run build` succeeds across all workspaces.
- [ ] `npm test` passes with all unit and contract tests green.
- [ ] `npm run demo` and `node examples/ecommerce-money-flow/dist/index.js` complete cleanly.
- [ ] Public exports and docs (`README.md`, `docs/*.md`) reflect any new symbols or capabilities.
