import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { ConnectDataError } from '../connect/data.js';
import type { DebeziumSignal } from '../connect/signals.js';
import type { DebeziumServer } from './debezium-server.js';

const DEFAULT_HOST = '127.0.0.1';
const DEFAULT_PORT = 8080;
const MAX_REQUEST_BYTES = 1_048_576;

export interface DebeziumServerApiOptions {
  readonly host?: string;
  readonly port?: number;
  readonly enabled?: boolean;
}

export interface DebeziumServerApiAddress {
  readonly host: string;
  readonly port: number;
}

/** HTTP signal and health endpoints for an embedded Debezium Server. */
export class DebeziumServerApi<R = unknown> {
  private readonly host: string;
  private readonly port: number;
  private readonly enabled: boolean;
  private server: Server | undefined;
  private closeOperation: Promise<void> | null = null;

  constructor(
    private readonly debeziumServer: Pick<DebeziumServer<R>, 'state' | 'isReady' | 'isRunning' | 'getSignaler'>,
    options: DebeziumServerApiOptions = {},
  ) {
    this.host = options.host ?? DEFAULT_HOST;
    this.port = options.port ?? DEFAULT_PORT;
    this.enabled = options.enabled ?? false;
    if (!Number.isSafeInteger(this.port) || this.port < 0 || this.port > 65_535) {
      throw new ConnectDataError('Debezium Server API port must be an integer between 0 and 65535');
    }
  }

  listen(): Promise<DebeziumServerApiAddress> {
    if (this.server !== undefined) return Promise.reject(new ConnectDataError('Debezium Server API is already listening'));
    this.closeOperation = null;
    const server = createServer((request, response) => {
      void this.handle(request, response).catch((error: unknown) => this.sendError(response, error));
    });
    this.server = server;
    return new Promise((resolve, reject) => {
      const onError = (error: Error): void => {
        server.off('listening', onListening);
        this.server = undefined;
        reject(error);
      };
      const onListening = (): void => {
        server.off('error', onError);
        const address = server.address();
        if (address === null || typeof address === 'string') {
          this.server = undefined;
          reject(new ConnectDataError('Debezium Server API did not bind to a TCP port'));
          return;
        }
        resolve(Object.freeze({ host: this.host, port: (address as AddressInfo).port }));
      };
      server.once('error', onError);
      server.once('listening', onListening);
      server.listen(this.port, this.host);
    });
  }

  /** Calls `close()` at the end of an `await using` scope. */
  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  close(): Promise<void> {
    if (this.closeOperation !== null) return this.closeOperation;
    const server = this.server;
    if (server === undefined) return Promise.resolve();
    this.closeOperation = new Promise((resolve, reject) => {
      server.close((error) => {
        this.server = undefined;
        if (error !== undefined) reject(error);
        else resolve();
      });
    });
    return this.closeOperation;
  }

  private async handle(request: IncomingMessage, response: ServerResponse): Promise<void> {
    const path = new URL(request.url ?? '/', 'http://localhost').pathname;
    if (path === '/api/signals') {
      if (request.method !== 'POST') {
        this.sendJson(response, 405, { error: 'Method not allowed' });
        return;
      }
      if (!this.enabled || !this.debeziumServer.isRunning) {
        response.statusCode = 503;
        response.end();
        return;
      }
      const signal = parseSignal(await readJsonObject(request));
      this.debeziumServer.getSignaler().signal(signal);
      response.statusCode = 202;
      response.end();
      return;
    }

    if (path === '/q/health/live' && request.method === 'GET') {
      const live = this.debeziumServer.state !== 'stopped' && this.debeziumServer.state !== 'failed';
      this.sendHealth(response, live, 'debezium');
      return;
    }
    if (path === '/q/health/ready' && request.method === 'GET') {
      this.sendHealth(response, this.debeziumServer.isReady, 'debezium');
      return;
    }
    if (path === '/q/health' && request.method === 'GET') {
      const live = this.debeziumServer.state !== 'stopped' && this.debeziumServer.state !== 'failed';
      const checks = [
        { name: 'debezium', status: live ? 'UP' : 'DOWN' },
        { name: 'debezium-ready', status: this.debeziumServer.isReady ? 'UP' : 'DOWN' },
      ];
      const healthy = checks.every((check) => check.status === 'UP');
      this.sendJson(response, healthy ? 200 : 503, { status: healthy ? 'UP' : 'DOWN', checks });
      return;
    }
    this.sendJson(response, 404, { error: 'Endpoint does not exist' });
  }

  private sendHealth(response: ServerResponse, healthy: boolean, name: string): void {
    this.sendJson(response, healthy ? 200 : 503, {
      status: healthy ? 'UP' : 'DOWN',
      checks: [{ name, status: healthy ? 'UP' : 'DOWN' }],
    });
  }

  private sendJson(response: ServerResponse, status: number, value: unknown): void {
    response.statusCode = status;
    response.setHeader('content-type', 'application/json; charset=utf-8');
    response.end(JSON.stringify(value));
  }

  private sendError(response: ServerResponse, error: unknown): void {
    if (response.headersSent) {
      response.destroy(error instanceof Error ? error : undefined);
      return;
    }
    if (error instanceof ApiRequestError) {
      this.sendJson(response, error.status, { error: error.message });
      return;
    }
    if (error instanceof ConnectDataError) {
      this.sendJson(response, 400, { error: error.message });
      return;
    }
    this.sendJson(response, 500, { error: error instanceof Error ? error.message : String(error) });
  }
}

async function readJsonObject(request: IncomingMessage): Promise<Record<string, unknown>> {
  const chunks: Buffer[] = [];
  let size = 0;
  let tooLarge = false;
  for await (const chunk of request) {
    const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk as Uint8Array);
    size += bytes.byteLength;
    if (size > MAX_REQUEST_BYTES) tooLarge = true;
    else if (!tooLarge) chunks.push(bytes);
  }
  if (tooLarge) throw new ApiRequestError(413, 'Request body exceeds the 1 MiB limit');
  let value: unknown;
  try {
    value = JSON.parse(Buffer.concat(chunks).toString('utf8')) as unknown;
  } catch (error) {
    throw new ApiRequestError(400, 'Request body must be valid JSON', { cause: error });
  }
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new ApiRequestError(400, 'Request body must be a JSON object');
  }
  return value as Record<string, unknown>;
}

function parseSignal(value: Record<string, unknown>): DebeziumSignal {
  const { id, type, data, additionalData } = value;
  if (typeof id !== 'string' || id.length === 0) throw new ApiRequestError(400, 'Signal id must be a non-empty string');
  if (typeof type !== 'string' || type.length === 0) throw new ApiRequestError(400, 'Signal type must be a non-empty string');
  if (typeof data !== 'string') throw new ApiRequestError(400, 'Signal data must be a string');
  if (additionalData !== undefined && (typeof additionalData !== 'object' || additionalData === null || Array.isArray(additionalData))) {
    throw new ApiRequestError(400, 'Signal additionalData must be an object');
  }
  return Object.freeze({
    id,
    type,
    data,
    ...(additionalData === undefined ? {} : { additionalData: Object.freeze({ ...(additionalData as Record<string, unknown>) }) }),
  });
}

class ApiRequestError extends Error {
  constructor(readonly status: number, message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = new.target.name;
  }
}
