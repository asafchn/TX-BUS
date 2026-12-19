import type { IncomingMessage, ServerResponse } from 'node:http';
import type { DemoState, NodeFlashStatus, SseEvent } from './types.js';

interface SseClient {
  res: ServerResponse;
  keepaliveTimer: ReturnType<typeof setInterval>;
}

export interface EventBusOptions {
  keepaliveIntervalMs?: number;
}

/**
 * Lightweight Server-Sent Events (SSE) fan-out hub emitting `flow`, `node`, and
 * `state` JSON events with keepalive comments and clean disconnect handling.
 */
export class EventBus {
  private readonly clients = new Set<SseClient>();
  private readonly keepaliveIntervalMs: number;

  constructor(opts: EventBusOptions = {}) {
    this.keepaliveIntervalMs = Math.max(10, opts.keepaliveIntervalMs ?? 15_000);
  }

  get clientCount(): number {
    return this.clients.size;
  }

  addClient(req: IncomingMessage, res: ServerResponse, initialState: DemoState): void {
    res.writeHead(200, {
      'Content-Type': 'text/event-stream; charset=utf-8',
      'Cache-Control': 'no-cache, no-transform',
      Connection: 'keep-alive',
      'X-Accel-Buffering': 'no',
      'Access-Control-Allow-Origin': '*',
      'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
      'Access-Control-Allow-Headers': 'Content-Type',
    });

    res.write(': connected\n\n');

    const client: SseClient = {
      res,
      keepaliveTimer: setInterval(() => {
        if (!res.writableEnded) {
          res.write(': keepalive\n\n');
        }
      }, this.keepaliveIntervalMs),
    };
    client.keepaliveTimer.unref?.();
    this.clients.add(client);

    const cleanup = (): void => {
      if (!this.clients.has(client)) {
        return;
      }
      clearInterval(client.keepaliveTimer);
      this.clients.delete(client);
    };

    req.on('close', cleanup);
    res.on('close', cleanup);
    res.on('error', cleanup);

    this.sendToClient(client, { type: 'state', state: initialState });
  }

  emitFlow(from: string, to: string, label?: string, color?: string): void {
    this.broadcast({
      type: 'flow',
      from,
      to,
      ...(label !== undefined ? { label } : {}),
      ...(color !== undefined ? { color } : {}),
    });
  }

  emitNode(id: string, status: NodeFlashStatus, message?: string): void {
    this.broadcast({
      type: 'node',
      id,
      status,
      ...(message !== undefined ? { message } : {}),
    });
  }

  emitState(state: DemoState): void {
    this.broadcast({ type: 'state', state });
  }

  broadcast(event: SseEvent): void {
    for (const client of this.clients) {
      this.sendToClient(client, event);
    }
  }

  close(): void {
    for (const client of this.clients) {
      clearInterval(client.keepaliveTimer);
      if (!client.res.writableEnded) {
        client.res.end();
      }
    }
    this.clients.clear();
  }

  private sendToClient(client: SseClient, event: SseEvent): void {
    if (client.res.writableEnded) {
      clearInterval(client.keepaliveTimer);
      this.clients.delete(client);
      return;
    }
    try {
      client.res.write(`data: ${JSON.stringify(event)}\n\n`);
    } catch {
      clearInterval(client.keepaliveTimer);
      this.clients.delete(client);
    }
  }
}
