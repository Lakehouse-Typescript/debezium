/// <reference lib="esnext.disposable" preserve="true" />
import { optionalDependency } from '../core/optional-dependency.js';
import type { ConnectorConfig } from '../connect/connector.js';
import { ConnectDataError } from '../connect/data.js';
import { EngineChangeEvent, engineFormatSelectionFromConfig, type EngineFormatSelection, type EngineSerializationFormat } from '../engine/record-format.js';
import type { SourceRecord } from '../connect/record.js';
import type { DebeziumServerBatchAcknowledger, DebeziumServerSink } from './debezium-server.js';

const infinispan = optionalDependency<typeof import('infinispan')>('infinispan');

export type InfinispanServerRecord = SourceRecord | EngineChangeEvent;

export interface InfinispanCacheEntry {
  readonly key: string;
  readonly value: string;
}

export interface InfinispanServerClient {
  putAll(entries: readonly InfinispanCacheEntry[]): Promise<unknown>;
  disconnect(): Promise<void>;
}

export interface InfinispanServerSinkOptions {
  readonly host: string;
  readonly port?: number;
  readonly cacheName: string;
  readonly username?: string;
  readonly password?: string;
  readonly format?: EngineSerializationFormat;
  readonly client?: InfinispanServerClient;
}

const DEFAULT_PORT = 11_222;

/** Publishes serialized Debezium Server events to an Infinispan Hot Rod cache. */
export class InfinispanServerSink implements DebeziumServerSink<InfinispanServerRecord> {
  private readonly client: InfinispanServerClient | undefined;
  private readonly host: string;
  private readonly port: number;
  private readonly cacheName: string;
  private readonly username: string | undefined;
  private readonly password: string | undefined;
  private readonly format: EngineSerializationFormat;
  private connectedClient: InfinispanServerClient | undefined;
  private started = false;
  private closed = false;

  static fromConfig(config: ConnectorConfig): InfinispanServerSink {
    const prefix = 'debezium.sink.infinispan.';
    const get = (name: string): unknown => configValue(config, prefix + name);
    const host = stringValue(get('server.host'), prefix + 'server.host');
    const cacheName = stringValue(get('cache'), prefix + 'cache');
    if (host === undefined) throw new ConnectDataError(`${prefix}server.host is required`);
    if (cacheName === undefined) throw new ConnectDataError(`${prefix}cache is required`);
    const format = engineFormatSelectionFromConfig(config)?.value ?? 'json';
    return new InfinispanServerSink({
      host,
      port: integerValue(get('server.port'), DEFAULT_PORT, `${prefix}server.port`),
      cacheName,
      ...(stringValue(get('user'), `${prefix}user`) === undefined ? {} : { username: stringValue(get('user'), `${prefix}user`)! }),
      ...(stringValue(get('password'), `${prefix}password`) === undefined ? {} : { password: stringValue(get('password'), `${prefix}password`)! }),
      format,
    });
  }

  constructor(options: InfinispanServerSinkOptions) {
    if (options.host.trim().length === 0) throw new ConnectDataError('Infinispan server host must not be empty');
    if (options.cacheName.trim().length === 0) throw new ConnectDataError('Infinispan cache name must not be empty');
    this.host = options.host;
    this.port = integerValue(options.port, DEFAULT_PORT, 'Infinispan server port');
    if (this.port > 65_535) throw new ConnectDataError('Infinispan server port must be at most 65535');
    this.cacheName = options.cacheName;
    this.username = options.username;
    this.password = options.password;
    this.format = options.format ?? 'json';
    this.client = options.client;
  }

  engineFormatSelection(): EngineFormatSelection {
    if (this.format === 'connect') return { value: 'connect' };
    return { key: 'json', value: this.format, header: 'json' };
  }

  async start(): Promise<void> {
    if (this.closed) throw new ConnectDataError('Infinispan sink is closed');
    if (this.started) throw new ConnectDataError('Infinispan sink has already started');
    this.connectedClient = this.client ?? await createInfinispanClient({
      host: this.host,
      port: this.port,
      cacheName: this.cacheName,
      ...(this.username === undefined || this.password === undefined ? {} : {
        username: this.username,
        password: this.password,
      }),
    });
    this.started = true;
  }

  async writeBatch(
    records: readonly InfinispanServerRecord[],
    acknowledgeRecord?: DebeziumServerBatchAcknowledger<InfinispanServerRecord>,
  ): Promise<void> {
    if (this.closed) throw new ConnectDataError('Infinispan sink is closed');
    if (!this.started || this.connectedClient === undefined) throw new ConnectDataError('Infinispan sink has not started');
    const entries = new Map<string, string>();
    for (const record of records) {
      const { key, value } = recordKeyAndValue(record);
      if (value === null || value === undefined) continue;
      if (key === null || key === undefined) throw new ConnectDataError('Infinispan cache entries require a non-null key');
      entries.set(cacheText(key, 'key'), cacheText(value, 'value'));
    }
    if (entries.size > 0) {
      await this.connectedClient.putAll([...entries].map(([key, value]) => Object.freeze({ key, value })));
    }
    for (const record of records) acknowledgeRecord?.(record);
  }

  supportsTombstoneEvents(): boolean {
    return true;
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    this.started = false;
    const client = this.connectedClient;
    this.connectedClient = undefined;
    if (client !== undefined) await client.disconnect();
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }
}

interface InfinispanConnectionOptions {
  readonly host: string;
  readonly port: number;
  readonly cacheName: string;
  readonly username?: string;
  readonly password?: string;
}

async function createInfinispanClient(options: InfinispanConnectionOptions): Promise<InfinispanServerClient> {
  const connected = await infinispan.client(
    { host: options.host, port: options.port },
    {
      cacheName: options.cacheName,
      dataFormat: { keyType: 'text/plain', valueType: 'text/plain' },
      ...(options.username === undefined || options.password === undefined ? {} : {
        authentication: {
          enabled: true,
          userName: options.username,
          password: options.password,
        },
      }),
    },
  );
  return {
    putAll: (entries) => connected.putAll([...entries]),
    disconnect: () => connected.disconnect(),
  };
}

function recordKeyAndValue(record: InfinispanServerRecord): { readonly key: unknown; readonly value: unknown } {
  if (!(record instanceof EngineChangeEvent)) return { key: record.key, value: record.value };
  if (record.format?.value === 'connect') {
    return { key: record.sourceRecord.key, value: record.sourceRecord.value };
  }
  return { key: record.key, value: record.value };
}

function cacheText(value: unknown, name: string): string {
  if (typeof value === 'string') return value;
  if (value instanceof Uint8Array) return Buffer.from(value).toString('base64');
  try {
    const serialized = JSON.stringify(value);
    if (serialized !== undefined) return serialized;
  } catch (error) {
    throw new ConnectDataError(`Infinispan ${name} could not be serialized`, { cause: error });
  }
  throw new ConnectDataError(`Infinispan ${name} could not be serialized`);
}

function configValue(config: ConnectorConfig, name: string): unknown {
  const direct = config[name];
  if (direct !== undefined) return direct;
  const folded = name.toLowerCase();
  const match = Object.keys(config).find((key) => key.toLowerCase() === folded);
  return match === undefined ? undefined : config[match];
}

function stringValue(value: unknown, name: string): string | undefined {
  if (value === undefined || value === null || value === '') return undefined;
  if (typeof value !== 'string') throw new ConnectDataError(`${name} must be a string`);
  return value;
}

function integerValue(value: unknown, defaultValue: number, name: string): number {
  const result = value === undefined || value === null || value === '' ? defaultValue : Number(value);
  if (!Number.isSafeInteger(result) || result <= 0) throw new ConnectDataError(`${name} must be a positive integer`);
  return result;
}
