import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { consoleLogger, formatErrorMessage, noopLogger, type Logger } from '@txbus/core';
import { DemoEngine } from './engine.js';
import { EventBus } from './event-bus.js';
import { connectLiveInfra, loadInfraConfig } from './infra.js';
import type { ConfigUpdateInput, DemoState, TransactionResult } from './types.js';

export interface DemoEngineLike {
  getState(): DemoState;
  updateConfig(input: ConfigUpdateInput): DemoState;
  triggerTransaction(input?: {
    amountCents?: number;
    tier?: 'vip' | 'standard';
  }): Promise<TransactionResult>;
  replayDlq(): Promise<{ replayedCount: number; state: DemoState }>;
  reset(): Promise<DemoState>;
}

const CORS_HEADERS: Record<string, string> = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
  'Access-Control-Allow-Headers': 'Content-Type',
};

function sendJson(res: ServerResponse, statusCode: number, body: unknown): void {
  const payload = JSON.stringify(body);
  res.writeHead(statusCode, {
    'Content-Type': 'application/json; charset=utf-8',
    ...CORS_HEADERS,
  });
  res.end(payload);
}

async function readJsonBody(req: IncomingMessage): Promise<Record<string, unknown>> {
  const chunks: Buffer[] = [];
  for await (const chunk of req) {
    chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
  }
  const raw = Buffer.concat(chunks).toString('utf8').trim();
  if (raw.length === 0) {
    return {};
  }
  const parsed: unknown = JSON.parse(raw);
  if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new Error('Request body must be a JSON object');
  }
  return parsed as Record<string, unknown>;
}

export function createDemoServer(
  engine: DemoEngineLike,
  eventBus: EventBus,
  logger: Logger = noopLogger,
): Server {
  return createServer((req, res) => {
    void (async () => {
      const method = req.method ?? 'GET';
      const url = new URL(req.url ?? '/', `http://${req.headers.host ?? 'localhost'}`);
      const path = url.pathname;

      if (method === 'OPTIONS') {
        res.writeHead(204, CORS_HEADERS);
        res.end();
        return;
      }

      if (method === 'GET' && path === '/api/health') {
        sendJson(res, 200, { ok: true });
        return;
      }

      if (method === 'GET' && path === '/api/state') {
        sendJson(res, 200, engine.getState());
        return;
      }

      if (method === 'GET' && path === '/api/events') {
        eventBus.addClient(req, res, engine.getState());
        return;
      }

      if (method === 'POST' && path === '/api/config') {
        const body = await readJsonBody(req);
        const state = engine.updateConfig(body as ConfigUpdateInput);
        sendJson(res, 200, state);
        return;
      }

      if (method === 'POST' && path === '/api/transactions') {
        const body = await readJsonBody(req);
        const amountCents =
          typeof body['amountCents'] === 'number' ? body['amountCents'] : undefined;
        const tier =
          body['tier'] === 'standard' || body['tier'] === 'vip' ? body['tier'] : undefined;
        const result = await engine.triggerTransaction({ amountCents, tier });
        sendJson(res, 200, result);
        return;
      }

      if (method === 'POST' && path === '/api/dlq/replay') {
        const result = await engine.replayDlq();
        sendJson(res, 200, result);
        return;
      }

      if (method === 'POST' && path === '/api/reset') {
        const state = await engine.reset();
        sendJson(res, 200, state);
        return;
      }

      sendJson(res, 404, { error: 'Not found' });
    })().catch((err: unknown) => {
      logger.error('HTTP request error', { error: formatErrorMessage(err) });
      if (!res.headersSent) {
        sendJson(res, 400, { error: formatErrorMessage(err) });
      } else if (!res.writableEnded) {
        res.end();
      }
    });
  });
}

async function main(): Promise<void> {
  const port = Number.parseInt(process.env['PORT'] ?? '4000', 10) || 4000;
  const logger = consoleLogger('txbus-live-demo');
  const infraConfig = loadInfraConfig();
  logger.info(
    'Connecting to real Postgres, Redis, Redpanda/Kafka, LocalStack SQS+SNS, and RabbitMQ...',
  );
  const infra = await connectLiveInfra(infraConfig, logger);

  const eventBus = new EventBus();
  const engine = new DemoEngine(infra, eventBus, logger);
  await engine.start();

  const server = createDemoServer(engine, eventBus, logger);

  await new Promise<void>((resolveListen) => {
    server.listen(port, '0.0.0.0', () => {
      logger.info(`TxBus Live Demo API + SSE listening on http://0.0.0.0:${port}`);
      resolveListen();
    });
  });

  const shutdown = async (signal: string): Promise<void> => {
    logger.info(`Shutting down (${signal})...`);
    eventBus.close();
    await new Promise<void>((resolveClose) => server.close(() => resolveClose()));
    await engine.stop();
    await infra.close();
    process.exit(0);
  };

  process.on('SIGINT', () => void shutdown('SIGINT'));
  process.on('SIGTERM', () => void shutdown('SIGTERM'));
}

const isEntrypoint =
  process.argv[1] !== undefined &&
  import.meta.url === pathToFileURL(resolve(process.argv[1])).href;

if (isEntrypoint) {
  main().catch((err: unknown) => {
    const logger = consoleLogger('txbus-live-demo');
    logger.error('Fatal startup error', { error: formatErrorMessage(err) });
    process.exit(1);
  });
}
