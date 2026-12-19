/**
 * Recipe: Two-Layer Money-Moving Service (PostgreSQL Outbox + Idempotency)
 *
 * Demonstrates the end-to-end crash-safe financial pipeline:
 * - Layer 1 (HTTP Ingress): `createHttpIdempotencyGuard` (`leaseTtlSeconds: 30`) +
 *   atomic `withPostgresTransaction` (`INSERT INTO orders ... ON CONFLICT (idempotency_key) DO NOTHING RETURNING *`;
 *   only enqueue `payment.charge` when `rows.length === 1` so HTTP idempotency `complete()` failures
 *   never cause duplicate orders or dual-writes).
 * - Layer 2 (Payment Consumer): `executeMoneyMovement` with:
 *   1. Deterministic `externalIdempotencyKey = "charge-order-${orderId}"`
 *   2. Local `payments` table check (`findExistingLocalRecord`)
 *   3. `>23h` & `x-txbus-replayed-from` `reconcileExternalProvider` check using immutable `orderCreatedAt`
 *      and `msg.headers` (handles Stripe's 24-hour idempotency cache expiry!)
 *   4. Atomic Postgres commit (`INSERT INTO payments ... ON CONFLICT DO NOTHING RETURNING id` — skips
 *      `UPDATE orders` & `bus.enqueueInTx('payment.ok')` if `rows.length === 0`!)
 *   5. Short `idempotencyLeaseTtlSeconds: 60` + strict ack-last
 */

import { randomUUID } from 'node:crypto';
import {
  consoleLogger,
  createHttpIdempotencyGuard,
  createTxBus,
  executeMoneyMovement,
  IdempotencyConflictError,
  NonRetryableError,
  RetryableError,
  type HttpIdempotencyGuard,
  type IdempotencyStore,
  type Logger,
  type MessageBrokerAdapter,
  type MoneyMovementResult,
  type OutboxRelay,
  type SubscriptionHandle,
  type TxBus,
} from '@txbus/core';
import {
  postgresDeadLetters,
  postgresIdempotency,
  postgresOutbox,
  withPostgresTransaction,
  type SqlExecutor,
  type SqlPoolLike,
} from '@txbus/adapter-postgres';

export interface StripeChargeResult {
  providerChargeId: string;
  status: 'succeeded';
  amountCents: number;
  currency: string;
}

export interface PaymentProviderClient {
  createCharge(input: {
    orderId: string;
    customerId: string;
    amountCents: number;
    currency: string;
    idempotencyKey: string;
  }): Promise<StripeChargeResult>;

  /**
   * Used when a message is older than 23h OR carries `x-txbus-replayed-from`,
   * because Stripe's idempotency key cache expires after 24 hours.
   */
  findChargeByIdempotencyKey(
    idempotencyKey: string,
  ): Promise<StripeChargeResult | null>;
}

export interface OrderRecord {
  orderId: string;
  customerId: string;
  amountCents: number;
  currency: string;
  status: 'PENDING' | 'PAID';
  createdAt: string;
}

export interface PaymentRecord {
  paymentId: string;
  orderId: string;
  providerChargeId: string;
  externalIdempotencyKey: string;
  amountCents: number;
  currency: string;
}

export interface PaymentChargeCommand {
  orderId: string;
  customerId: string;
  amountCents: number;
  currency: string;
  /** Immutable ISO-8601 timestamp from original order creation (survives DLQ replays). */
  orderCreatedAt: string;
}

export interface PaymentOkEvent {
  orderId: string;
  paymentId: string;
  providerChargeId: string;
  amountCents: number;
  currency: string;
}

export interface CreateOrderHttpRequest {
  idempotencyKey: string;
  customerId: string;
  amountCents: number;
  currency: string;
}

export interface CreateOrderHttpResponse {
  statusCode: 201 | 200 | 409 | 400;
  body:
    | { order: OrderRecord; replayed: boolean }
    | { error: string; code: string };
}

export interface MoneyServiceDependencies {
  pool: SqlPoolLike;
  /** Any `MessageBrokerAdapter` (e.g., `sqsBroker(...)`, `rabbitmqBroker(...)`, `kafkaBroker(...)`). */
  broker: MessageBrokerAdapter;
  provider: PaymentProviderClient;
  /** Optional external `IdempotencyStore` (e.g., `redisIdempotency`). Defaults to `postgresIdempotency`. */
  idempotencyStore?: IdempotencyStore;
  now?: () => Date;
  logger?: Logger;
}

export type MoneyServiceBus = TxBus<SqlExecutor, { primary: MessageBrokerAdapter }>;

export interface MoneyService {
  bus: MoneyServiceBus;
  httpGuard: HttpIdempotencyGuard;
  handleCreateOrderHttp(req: CreateOrderHttpRequest): Promise<CreateOrderHttpResponse>;
  startWorkers(): Promise<{
    relay: OutboxRelay;
    paymentSub: SubscriptionHandle;
    stop(): Promise<void>;
  }>;
}

interface OrderRow {
  id: string;
  customer_id: string;
  amount_cents: number | string;
  currency: string;
  status: 'PENDING' | 'PAID';
  created_at: Date | string;
}

interface PaymentRow {
  id: string;
  order_id: string;
  provider_charge_id: string;
  external_idempotency_key: string;
  amount_cents: number | string;
  currency: string;
}

// Conservative 23h window against Stripe's 24h idempotency cache + clock skew.
const STRIPE_IDEMPOTENCY_CACHE_WINDOW_MS = 23 * 60 * 60 * 1000;

function mapOrderRow(row: OrderRow): OrderRecord {
  const createdAt =
    row.created_at instanceof Date
      ? row.created_at.toISOString()
      : new Date(row.created_at).toISOString();
  return {
    orderId: row.id,
    customerId: row.customer_id,
    amountCents: Number(row.amount_cents),
    currency: row.currency,
    status: row.status,
    createdAt,
  };
}

function mapPaymentRow(row: PaymentRow): PaymentRecord {
  return {
    paymentId: row.id,
    orderId: row.order_id,
    providerChargeId: row.provider_charge_id,
    externalIdempotencyKey: row.external_idempotency_key,
    amountCents: Number(row.amount_cents),
    currency: row.currency,
  };
}

/**
 * Builds a complete, production-structured two-layer money-moving service.
 */
export function createMoneyService(deps: MoneyServiceDependencies): MoneyService {
  const logger = deps.logger ?? consoleLogger('money-service');
  const idempotency = deps.idempotencyStore ?? postgresIdempotency(deps.pool);
  const now = deps.now ?? (() => new Date());

  const bus: MoneyServiceBus = createTxBus({
    outbox: postgresOutbox(deps.pool),
    deadLetters: postgresDeadLetters(deps.pool),
    idempotency,
    brokers: { primary: deps.broker },
    defaultBroker: 'primary',
    logger,
  });

  // Layer 1: Owner-fenced HTTP Idempotency-Key guard
  // Short in-flight lease (30s) avoids locking out retries for 24h if a worker crashes mid-request.
  const httpGuard = createHttpIdempotencyGuard(idempotency, {
    ttlSeconds: 86_400,
    leaseTtlSeconds: 30,
    keyPrefix: 'http:create-order:',
    logger,
  });

  /**
   * Layer 1 HTTP handler:
   * - Validates integer cents & required fields (blocks NaN, floats, <= 0, empty currency)
   * - Guards against concurrent duplicates (409 Conflict) and caches completed responses (200)
   * - Enforces DB-level idempotency via `orders.idempotency_key` (`ON CONFLICT DO NOTHING RETURNING *`)
   *   so even if `httpGuard` `complete()` fails after DB commit, a retry returns the existing order
   *   without inserting a duplicate order or enqueuing a second `payment.charge`!
   */
  async function handleCreateOrderHttp(
    req: CreateOrderHttpRequest,
  ): Promise<CreateOrderHttpResponse> {
    if (
      !req.idempotencyKey ||
      !req.customerId ||
      !req.currency ||
      !Number.isSafeInteger(req.amountCents) ||
      req.amountCents <= 0
    ) {
      return {
        statusCode: 400,
        body: { error: 'Invalid order creation request', code: 'VALIDATION_ERROR' },
      };
    }

    try {
      const { replayed, result } = await httpGuard.execute<{
        order: OrderRecord;
        created: boolean;
      }>(req.idempotencyKey, async () => {
        const orderId = randomUUID();
        const createdAt = now();

        return withPostgresTransaction(deps.pool, async (tx) => {
          const insertRes = await tx.query<OrderRow>(
            `INSERT INTO orders (
               id, customer_id, amount_cents, currency, status, idempotency_key, created_at
             )
             VALUES ($1, $2, $3, $4, 'PENDING', $5, $6)
             ON CONFLICT (idempotency_key) DO NOTHING
             RETURNING id, customer_id, amount_cents, currency, status, created_at`,
            [
              orderId,
              req.customerId,
              req.amountCents,
              req.currency,
              req.idempotencyKey,
              createdAt,
            ],
          );

          const insertedRow = insertRes.rows[0];
          if (insertedRow) {
            const order = mapOrderRow(insertedRow);
            await bus.enqueueInTx<PaymentChargeCommand>(tx, {
              destination: 'payment.charge',
              partitionKey: order.orderId,
              idempotencyKey: `charge-order-${order.orderId}`,
              correlationId: order.orderId,
              occurredAt: createdAt,
              payload: {
                orderId: order.orderId,
                customerId: order.customerId,
                amountCents: order.amountCents,
                currency: order.currency,
                orderCreatedAt: order.createdAt,
              },
            });
            return { order, created: true };
          }

          // Previous attempt committed to Postgres, then failed before `httpGuard` cached it.
          const existingRes = await tx.query<OrderRow>(
            `SELECT id, customer_id, amount_cents, currency, status, created_at
             FROM orders
             WHERE idempotency_key = $1
             LIMIT 1`,
            [req.idempotencyKey],
          );
          const existingRow = existingRes.rows[0];
          if (!existingRow) {
            throw new RetryableError('Order idempotency conflict could not locate existing row');
          }
          return { order: mapOrderRow(existingRow), created: false };
        });
      });

      return {
        statusCode: replayed || !result.created ? 200 : 201,
        body: { order: result.order, replayed: replayed || !result.created },
      };
    } catch (err) {
      if (err instanceof IdempotencyConflictError) {
        return {
          statusCode: 409,
          body: { error: err.message, code: err.code },
        };
      }
      throw err;
    }
  }

  /**
   * Layer 2 Consumer:
   * Executes the external payment charge and commits local ledger + `payment.ok`
   * outbox event inside one Postgres transaction.
   *
   * Strict ack-last invariant:
   * `bus.subscribe` passes this handler to the broker adapter, which ONLY acks /
   * commits offsets after this function resolves cleanly.
   */
  async function startWorkers(): Promise<{
    relay: OutboxRelay;
    paymentSub: SubscriptionHandle;
    stop(): Promise<void>;
  }> {
    const relay = bus.createRelay({ batchSize: 50, pollIntervalMs: 200 });
    relay.start();

    const paymentSub = await bus.subscribe<PaymentChargeCommand>(
      'payment.charge',
      async (msg): Promise<void> => {
        const { orderId, customerId, amountCents, currency, orderCreatedAt } = msg.payload;
        if (
          !orderId ||
          !customerId ||
          !currency ||
          !Number.isSafeInteger(amountCents) ||
          amountCents <= 0
        ) {
          throw new NonRetryableError('Malformed payment.charge payload');
        }

        const externalIdempotencyKey = `charge-order-${orderId}`;
        const parsedOrderCreatedAt = orderCreatedAt ? new Date(orderCreatedAt) : msg.timestamp;
        const messageTimestamp = Number.isNaN(parsedOrderCreatedAt.getTime())
          ? msg.timestamp
          : parsedOrderCreatedAt;

        const findExistingPayment = async (executor: SqlExecutor): Promise<PaymentRecord | null> => {
          const res = await executor.query<PaymentRow>(
            `SELECT id, order_id, provider_charge_id, external_idempotency_key, amount_cents, currency
             FROM payments
             WHERE external_idempotency_key = $1
             LIMIT 1`,
            [externalIdempotencyKey],
          );
          const row = res.rows[0];
          return row ? mapPaymentRow(row) : null;
        };

        const outcome: MoneyMovementResult<StripeChargeResult, PaymentRecord> =
          await executeMoneyMovement<StripeChargeResult, PaymentRecord>({
            externalIdempotencyKey,
            headers: msg.headers,
            messageTimestamp,
            now,
            externalIdempotencyWindowMs: STRIPE_IDEMPOTENCY_CACHE_WINDOW_MS,

            // Step 1: Fast local ledger check prevents duplicate provider calls on replays.
            async findExistingLocalRecord(): Promise<PaymentRecord | null> {
              return findExistingPayment(deps.pool);
            },

            // Step 2: If message age >= 23h OR `x-txbus-replayed-from` is present (DLQ replay),
            // reconcile with Stripe first so we NEVER double-charge after cache expiry.
            async reconcileExternalProvider(key: string): Promise<StripeChargeResult | null> {
              return deps.provider.findChargeByIdempotencyKey(key);
            },

            // Step 3: Execute external charge with deterministic idempotency key.
            async executeExternalEffect(key: string): Promise<StripeChargeResult> {
              try {
                return await deps.provider.createCharge({
                  orderId,
                  customerId,
                  amountCents,
                  currency,
                  idempotencyKey: key,
                });
              } catch (err) {
                if (err instanceof NonRetryableError) {
                  throw err;
                }
                if (isPermanentCardError(err)) {
                  throw new NonRetryableError('Card declined permanently', { cause: err });
                }
                throw new RetryableError('Transient payment gateway error', {
                  cause: err,
                  retryAfterMs: 2_000,
                });
              }
            },

            // Step 4: Atomically persist payment + mark order PAID + enqueue `payment.ok`.
            // Only emits `payment.ok` when `INSERT ... ON CONFLICT DO NOTHING RETURNING id` actually inserted!
            async commitInTransaction(externalResult: StripeChargeResult): Promise<PaymentRecord> {
              const candidatePaymentId = randomUUID();
              return withPostgresTransaction(deps.pool, async (tx) => {
                const insertPayRes = await tx.query<{ id: string }>(
                  `INSERT INTO payments (
                     id, order_id, provider_charge_id, external_idempotency_key, amount_cents, currency
                   )
                   VALUES ($1, $2, $3, $4, $5, $6)
                   ON CONFLICT (external_idempotency_key) DO NOTHING
                   RETURNING id`,
                  [
                    candidatePaymentId,
                    orderId,
                    externalResult.providerChargeId,
                    externalIdempotencyKey,
                    externalResult.amountCents,
                    externalResult.currency,
                  ],
                );

                const insertedPay = insertPayRes.rows[0];
                if (!insertedPay) {
                  // Concurrent worker already committed this payment — return the real persisted record
                  // and skip duplicate `UPDATE orders` / `payment.ok` outbox insertion!
                  const existing = await findExistingPayment(tx);
                  if (!existing) {
                    throw new RetryableError(
                      `Payment conflict for "${externalIdempotencyKey}" could not read existing row`,
                    );
                  }
                  return existing;
                }

                await tx.query(
                  `UPDATE orders SET status = 'PAID' WHERE id = $1 AND status <> 'PAID'`,
                  [orderId],
                );

                await bus.enqueueInTx<PaymentOkEvent>(tx, {
                  destination: 'payment.ok',
                  partitionKey: orderId,
                  idempotencyKey: `payment.ok:${orderId}`,
                  correlationId: msg.correlationId ?? orderId,
                  causationId: msg.id,
                  payload: {
                    orderId,
                    paymentId: insertedPay.id,
                    providerChargeId: externalResult.providerChargeId,
                    amountCents: externalResult.amountCents,
                    currency: externalResult.currency,
                  },
                });

                return {
                  paymentId: insertedPay.id,
                  orderId,
                  providerChargeId: externalResult.providerChargeId,
                  externalIdempotencyKey,
                  amountCents: externalResult.amountCents,
                  currency: externalResult.currency,
                };
              });
            },
          });

        logger.info('Processed payment.charge', {
          orderId,
          status: outcome.status,
          reconciledFromProvider:
            outcome.status === 'EXECUTED' ? outcome.reconciledFromProvider : false,
        });
      },
      {
        consumerGroup: 'payment-worker',
        concurrency: 4,
        maxRetries: 5,
        retryBackoffMs: 1_000,
        idempotencyTtlSeconds: 86_400,
        idempotencyLeaseTtlSeconds: 60, // Short 60s lease so crashed workers don't block retries for 24h!
        dlqDestination: 'payment.charge.dlq',
      },
    );

    return {
      relay,
      paymentSub,
      async stop(): Promise<void> {
        await paymentSub.stop();
        await relay.stop();
        await bus.close();
      },
    };
  }

  return {
    bus,
    httpGuard,
    handleCreateOrderHttp,
    startWorkers,
  };
}

function isPermanentCardError(err: unknown): boolean {
  if (err !== null && typeof err === 'object' && 'statusCode' in err) {
    const code = (err as { statusCode?: unknown }).statusCode;
    return typeof code === 'number' && code >= 400 && code < 500 && code !== 429;
  }
  return false;
}
