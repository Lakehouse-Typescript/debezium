/// <reference lib="esnext.disposable" preserve="true" />
import { readFileSync } from 'node:fs';
import { optionalDependency } from '../core/optional-dependency.js';

import type { ConnectorConfig } from '../connect/connector.js';
import { ConnectDataError } from '../connect/data.js';
import { EngineChangeEvent, engineFormatSelectionFromConfig, type EngineFormatSelection, type EngineSerializationFormat } from '../engine/record-format.js';
import { SourceRecord, type RecordHeader } from '../connect/record.js';
import type { DebeziumServerBatchAcknowledger, DebeziumServerSink } from './debezium-server.js';

const optionalRedis = optionalDependency<typeof import('redis')>('redis');

export type RedisServerRecord = SourceRecord | EngineChangeEvent;
export type RedisMessageFormat = 'compact' | 'extended';

export interface RedisServerClient {
  connect(): Promise<unknown>;
  xAdd(stream: string, fields: Readonly<Record<string, string>>): Promise<unknown>;
  infoMemory(): Promise<string>;
  waitForReplica(timeoutMs: number): Promise<number>;
  destroy(): void;
}

export interface RedisServerSinkOptions {
  readonly address?: string;
  readonly database?: number;
  readonly username?: string;
  readonly password?: string;
  readonly sslEnabled?: boolean;
  readonly sslHostnameVerificationEnabled?: boolean;
  readonly sslTruststorePath?: string;
  readonly sslTruststorePassword?: string;
  readonly sslKeystorePath?: string;
  readonly sslKeystorePassword?: string;
  readonly sslKeystoreType?: string;
  readonly clusterEnabled?: boolean;
  readonly connectionTimeoutMs?: number;
  readonly socketTimeoutMs?: number;
  readonly retryInitialDelayMs?: number;
  readonly retryMaxDelayMs?: number;
  readonly maxRetries?: number;
  readonly batchSize?: number;
  readonly nullKey?: string;
  readonly nullValue?: string;
  readonly messageFormat?: RedisMessageFormat;
  readonly skipHeartbeatMessages?: boolean;
  readonly heartbeatPrefix?: string;
  readonly memoryLimitMb?: number;
  readonly bufferFillRate?: number;
  readonly maxUnchangedMemoryReadings?: number;
  readonly waitEnabled?: boolean;
  readonly waitTimeoutMs?: number;
  readonly waitRetryEnabled?: boolean;
  readonly waitRetryDelayMs?: number;
  readonly format?: EngineSerializationFormat;
  readonly streamNameMapper?: (destination: string) => string;
  readonly onError?: (error: Error) => void;
  readonly client?: RedisServerClient;
}

interface RedisPendingRecord {
  readonly record: RedisServerRecord;
  readonly stream: string;
  readonly fields: Readonly<Record<string, string>>;
  readonly size: number;
}

const DEFAULT_BATCH_SIZE = 500;
const DEFAULT_RETRY_INITIAL_DELAY_MS = 300;
const DEFAULT_RETRY_MAX_DELAY_MS = 10_000;
const DEFAULT_MAX_RETRIES = 10;
const DEFAULT_HEARTBEAT_PREFIX = '__debezium-heartbeat';
const DEFAULT_MEMORY_BUFFER_FILL_RATE = 30_000;
const DEFAULT_MAX_UNCHANGED_MEMORY_READINGS = 3;

/** Publishes Debezium Server events to Redis Streams. */
export class RedisServerSink implements DebeziumServerSink<RedisServerRecord> {
  private readonly client: RedisServerClient;
  private readonly batchSize: number;
  private readonly maxRetries: number;
  private readonly initialRetryDelayMs: number;
  private readonly maxRetryDelayMs: number;
  private readonly nullKey: string;
  private readonly nullValue: string;
  private readonly messageFormat: RedisMessageFormat;
  private readonly skipHeartbeatMessages: boolean;
  private readonly heartbeatPrefix: string;
  private readonly memoryLimitBytes: number;
  private readonly bufferFillRate: number;
  private readonly maxUnchangedMemoryReadings: number;
  private readonly waitEnabled: boolean;
  private readonly waitTimeoutMs: number;
  private readonly waitRetryEnabled: boolean;
  private readonly waitRetryDelayMs: number;
  private readonly format: EngineSerializationFormat;
  private readonly streamNameMapper: (destination: string) => string;
  private readonly memoryThreshold: RedisMemoryThreshold;
  private started = false;
  private closed = false;
  private stopping = false;

  static fromConfig(config: ConnectorConfig): RedisServerSink {
    const prefix = 'debezium.sink.redis.';
    const address = configString(config[prefix + 'address'], prefix + 'address', true)!;
    const messageFormat = configEnum(
      config[prefix + 'message.format'],
      ['compact', 'extended'] as const,
      'compact',
      prefix + 'message.format',
    );
    const database = configInteger(config[prefix + 'db.index'], 0, prefix + 'db.index');
    if (database > 15) throw new ConnectDataError(`${prefix}db.index must be between 0 and 15`);
    const memoryLimitMb = configInteger(config[prefix + 'memory.limit.mb'], 0, prefix + 'memory.limit.mb');
    const retryInitialDelayMs = configInteger(config[prefix + 'retry.initial.delay.ms'], DEFAULT_RETRY_INITIAL_DELAY_MS, prefix + 'retry.initial.delay.ms');
    const retryMaxDelayMs = configInteger(config[prefix + 'retry.max.delay.ms'], DEFAULT_RETRY_MAX_DELAY_MS, prefix + 'retry.max.delay.ms');
    const maxRetries = configInteger(config[prefix + 'retry.max.attempts'], DEFAULT_MAX_RETRIES, prefix + 'retry.max.attempts');
    const format = engineFormatSelectionFromConfig(config)?.value ?? 'json';
    const username = configString(config[prefix + 'user'], prefix + 'user');
    const password = configString(config[prefix + 'password'], prefix + 'password');
    const sslTruststorePath = configString(config[prefix + 'ssl.truststore.path'], prefix + 'ssl.truststore.path');
    const sslTruststorePassword = configString(config[prefix + 'ssl.truststore.password'], prefix + 'ssl.truststore.password');
    const sslKeystorePath = configString(config[prefix + 'ssl.keystore.path'], prefix + 'ssl.keystore.path');
    const sslKeystorePassword = configString(config[prefix + 'ssl.keystore.password'], prefix + 'ssl.keystore.password');
    const sslKeystoreType = configString(config[prefix + 'ssl.keystore.type'], prefix + 'ssl.keystore.type');
    const nullKey = configString(config[prefix + 'null.key'], prefix + 'null.key');
    const nullValue = configString(config[prefix + 'null.value'], prefix + 'null.value');
    const heartbeatPrefix = configString(
      config['debezium.source.topic.heartbeat.prefix'] ?? config['topic.heartbeat.prefix'],
      'debezium.source.topic.heartbeat.prefix',
    );

    return new RedisServerSink({
      address,
      database,
      ...(username === undefined ? {} : { username }),
      ...(password === undefined ? {} : { password }),
      sslEnabled: configBoolean(config[prefix + 'ssl.enabled'], false, prefix + 'ssl.enabled'),
      sslHostnameVerificationEnabled: configBoolean(config[prefix + 'ssl.hostname.verification.enabled'], false, prefix + 'ssl.hostname.verification.enabled'),
      ...(sslTruststorePath === undefined ? {} : { sslTruststorePath }),
      ...(sslTruststorePassword === undefined ? {} : { sslTruststorePassword }),
      ...(sslKeystorePath === undefined ? {} : { sslKeystorePath }),
      ...(sslKeystorePassword === undefined ? {} : { sslKeystorePassword }),
      sslKeystoreType: sslKeystoreType ?? 'JKS',
      clusterEnabled: configBoolean(config[prefix + 'cluster.enabled'], false, prefix + 'cluster.enabled'),
      connectionTimeoutMs: configInteger(config[prefix + 'connection.timeout.ms'], 2_000, prefix + 'connection.timeout.ms'),
      socketTimeoutMs: configInteger(config[prefix + 'socket.timeout.ms'], 2_000, prefix + 'socket.timeout.ms'),
      retryInitialDelayMs,
      retryMaxDelayMs,
      maxRetries,
      batchSize: configInteger(config[prefix + 'batch.size'], DEFAULT_BATCH_SIZE, prefix + 'batch.size'),
      nullKey: nullKey ?? 'default',
      nullValue: nullValue ?? 'default',
      messageFormat,
      skipHeartbeatMessages: configBoolean(config[prefix + 'skip.heartbeat.messages'], true, prefix + 'skip.heartbeat.messages'),
      heartbeatPrefix: heartbeatPrefix ?? DEFAULT_HEARTBEAT_PREFIX,
      memoryLimitMb,
      bufferFillRate: configInteger(config[prefix + 'buffer.fill.rate'], DEFAULT_MEMORY_BUFFER_FILL_RATE, prefix + 'buffer.fill.rate'),
      maxUnchangedMemoryReadings: configInteger(config[prefix + 'max.unchanged.memory.readings'], DEFAULT_MAX_UNCHANGED_MEMORY_READINGS, prefix + 'max.unchanged.memory.readings'),
      waitEnabled: configBoolean(config[prefix + 'wait.enabled'], false, prefix + 'wait.enabled'),
      waitTimeoutMs: configInteger(config[prefix + 'wait.timeout.ms'], 1_000, prefix + 'wait.timeout.ms'),
      waitRetryEnabled: configBoolean(config[prefix + 'wait.retry.enabled'], false, prefix + 'wait.retry.enabled'),
      waitRetryDelayMs: configInteger(config[prefix + 'wait.retry.delay.ms'], 1_000, prefix + 'wait.retry.delay.ms'),
      format,
    });
  }

  constructor(options: RedisServerSinkOptions) {
    this.batchSize = positiveInteger(options.batchSize ?? DEFAULT_BATCH_SIZE, 'batchSize');
    this.maxRetries = positiveInteger(options.maxRetries ?? DEFAULT_MAX_RETRIES, 'maxRetries');
    this.initialRetryDelayMs = positiveInteger(options.retryInitialDelayMs ?? DEFAULT_RETRY_INITIAL_DELAY_MS, 'retryInitialDelayMs');
    this.maxRetryDelayMs = positiveInteger(options.retryMaxDelayMs ?? DEFAULT_RETRY_MAX_DELAY_MS, 'retryMaxDelayMs');
    if (this.initialRetryDelayMs > this.maxRetryDelayMs) {
      throw new ConnectDataError('retryInitialDelayMs must not exceed retryMaxDelayMs');
    }
    this.nullKey = options.nullKey ?? 'default';
    this.nullValue = options.nullValue ?? 'default';
    this.messageFormat = options.messageFormat ?? 'compact';
    this.skipHeartbeatMessages = options.skipHeartbeatMessages ?? true;
    this.heartbeatPrefix = options.heartbeatPrefix ?? DEFAULT_HEARTBEAT_PREFIX;
    this.memoryLimitBytes = nonNegativeInteger(options.memoryLimitMb ?? 0, 'memoryLimitMb') * 1024 * 1024;
    this.bufferFillRate = nonNegativeInteger(options.bufferFillRate ?? DEFAULT_MEMORY_BUFFER_FILL_RATE, 'bufferFillRate');
    this.maxUnchangedMemoryReadings = positiveInteger(options.maxUnchangedMemoryReadings ?? DEFAULT_MAX_UNCHANGED_MEMORY_READINGS, 'maxUnchangedMemoryReadings');
    this.waitEnabled = (options.waitEnabled ?? false) && !(options.clusterEnabled ?? false);
    this.waitTimeoutMs = positiveInteger(options.waitTimeoutMs ?? 1_000, 'waitTimeoutMs');
    this.waitRetryEnabled = options.waitRetryEnabled ?? false;
    this.waitRetryDelayMs = positiveInteger(options.waitRetryDelayMs ?? 1_000, 'waitRetryDelayMs');
    this.format = options.format ?? 'json';
    this.streamNameMapper = options.streamNameMapper ?? ((destination) => destination);
    this.client = options.client ?? createRedisServerClient(options);
    this.memoryThreshold = new RedisMemoryThreshold(this.client, this.memoryLimitBytes, this.maxUnchangedMemoryReadings);
  }

  engineFormatSelection(): EngineFormatSelection {
    if (this.format === 'connect') return { value: 'connect' };
    return { key: 'json', value: this.format, header: 'json' };
  }

  async start(): Promise<void> {
    if (this.closed) throw new ConnectDataError('Redis server sink is closed');
    if (this.started) throw new ConnectDataError('Redis server sink has already started');
    await this.client.connect();
    this.started = true;
  }

  async writeBatch(
    records: readonly RedisServerRecord[],
    acknowledgeRecord?: DebeziumServerBatchAcknowledger<RedisServerRecord>,
  ): Promise<void> {
    if (this.closed) throw new ConnectDataError('Redis server sink is closed');
    if (!this.started) throw new ConnectDataError('Redis server sink has not started');

    const pending: RedisPendingRecord[] = [];
    for (const record of records) {
      const destination = destinationOf(record);
      const stream = this.streamNameMapper(destination);
      if (stream.length === 0) throw new ConnectDataError('Redis stream name mapper returned an empty stream name');
      if (this.skipHeartbeatMessages && stream.startsWith(this.heartbeatPrefix)) {
        acknowledgeRecord?.(record);
        continue;
      }
      const fields = this.messageFields(record);
      pending.push({ record, stream, fields, size: getRecordSize(stream, fields) });
    }

    for (let offset = 0; offset < pending.length; offset += this.batchSize) {
      await this.writeChunk(pending.slice(offset, offset + this.batchSize), acknowledgeRecord);
    }
  }

  supportsTombstoneEvents(): boolean {
    return true;
  }

  stopRequested(): void {
    this.stopping = true;
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    this.started = false;
    this.client.destroy();
  }

  [Symbol.dispose](): void {
    this.close();
  }

  private async writeChunk(
    chunk: readonly RedisPendingRecord[],
    acknowledgeRecord: DebeziumServerBatchAcknowledger<RedisServerRecord> | undefined,
  ): Promise<void> {
    let pending = [...chunk];
    let attempt = 0;
    while (pending.length > 0) {
      if (this.closed) throw new ConnectDataError('Redis server sink was closed while writing a batch');
      const first = pending[0]!;
      if (!await this.memoryThreshold.canWrite(first.size, pending.length, this.bufferFillRate)) {
        if (this.stopping) {
          throw new ConnectDataError(`Redis is over its memory limit; ${pending.length} record(s) will be sent after a restart`);
        }
        await delay(this.waitRetryDelayMs);
        continue;
      }

      const outcomes = await Promise.allSettled(pending.map(({ stream, fields }) => this.client.xAdd(stream, fields)));
      const succeeded: RedisPendingRecord[] = [];
      const failed: { item: RedisPendingRecord; error: unknown }[] = [];
      outcomes.forEach((outcome, index) => {
        const item = pending[index]!;
        if (outcome.status === 'fulfilled') succeeded.push(item);
        else failed.push({ item, error: outcome.reason });
      });

      let replicaWaitFailed = false;
      if (this.waitEnabled && succeeded.length > 0) {
        try {
          const reachedReplicas = await this.client.waitForReplica(this.waitTimeoutMs);
          replicaWaitFailed = reachedReplicas < 1;
        } catch {
          replicaWaitFailed = true;
        }
        if (replicaWaitFailed && this.waitRetryEnabled) {
          attempt++;
          if (attempt >= this.maxRetries) {
            throw new ConnectDataError(`Redis did not acknowledge a replica after ${attempt} attempts`);
          }
          pending = [...pending];
          await delay(this.waitRetryDelayMs);
          continue;
        }
      }

      for (const item of succeeded) acknowledgeRecord?.(item.record);
      if (failed.length === 0) return;

      attempt++;
      if (attempt >= this.maxRetries) {
        throw new ConnectDataError(`Could not write ${failed.length} Redis stream record(s) after ${attempt} attempts`, {
          cause: new AggregateError(failed.map(({ error }) => error), 'Redis XADD commands failed'),
        });
      }
      pending = failed.map(({ item }) => item);
      await delay(Math.min(this.initialRetryDelayMs * 2 ** (attempt - 1), this.maxRetryDelayMs));
    }
  }

  private messageFields(record: RedisServerRecord): Readonly<Record<string, string>> {
    const keyValue = record instanceof EngineChangeEvent ? record.key : record.key;
    const valueValue = record instanceof EngineChangeEvent ? record.value : record.value;
    const key = keyValue === null || keyValue === undefined ? this.nullKey : asString(keyValue);
    const value = valueValue === null || valueValue === undefined ? this.nullValue : asString(valueValue);
    if (this.messageFormat === 'compact') return Object.freeze({ [key]: value });

    const fields: Record<string, string> = { key, value };
    for (const header of headersOf(record)) {
      if (header.value === null || header.value === undefined) continue;
      fields[header.key.toUpperCase()] = asString(header.value);
    }
    return Object.freeze(fields);
  }
}

class RedisMemoryThreshold {
  private accumulatedMemory = 0;
  private previousUsedMemory = 0;
  private unchangedReadings = 0;

  constructor(
    private readonly client: RedisServerClient,
    private readonly memoryLimitBytes: number,
    private readonly maxUnchangedReadings: number,
  ) {}

  async canWrite(recordSize: number, batchSize: number, bufferFillRate: number): Promise<boolean> {
    const info = await this.client.infoMemory();
    const fields = new Map<string, number>();
    for (const line of info.split(/\r?\n/)) {
      const separator = line.indexOf(':');
      if (separator < 0) continue;
      const value = Number(line.slice(separator + 1));
      if (Number.isFinite(value)) fields.set(line.slice(0, separator), value);
    }
    const usedMemory = fields.get('used_memory') ?? 0;
    const configuredMaximum = fields.get('maxmemory') ?? 0;
    const maximumMemory = this.memoryLimitBytes === 0
      ? configuredMaximum
      : configuredMaximum === 0
        ? this.memoryLimitBytes
        : Math.min(configuredMaximum, this.memoryLimitBytes);
    if (maximumMemory === 0) return true;

    const previousAccumulatedMemory = this.accumulatedMemory;
    const batchMemory = recordSize * batchSize;
    if (usedMemory === this.previousUsedMemory) {
      if (this.unchangedReadings < this.maxUnchangedReadings) {
        this.unchangedReadings++;
        this.accumulatedMemory += batchMemory;
      } else if (this.unchangedReadings === this.maxUnchangedReadings) {
        this.unchangedReadings++;
      }
    } else {
      this.previousUsedMemory = usedMemory;
      this.accumulatedMemory = batchMemory;
      this.unchangedReadings = 0;
    }

    const estimate = usedMemory + this.accumulatedMemory + recordSize * bufferFillRate;
    if (estimate >= maximumMemory) {
      this.accumulatedMemory = previousAccumulatedMemory;
      return false;
    }
    return true;
  }
}

function createRedisServerClient(options: RedisServerSinkOptions): RedisServerClient {
  if (options.address === undefined) throw new ConnectDataError('Redis address is required when no client is supplied');
  const addresses = parseAddresses(options.address);
  const database = options.database ?? 0;
  const clusterEnabled = options.clusterEnabled ?? false;
  if (clusterEnabled && database !== 0) {
    throw new ConnectDataError('Redis Cluster mode supports database index 0 only');
  }
  const connectTimeout = options.connectionTimeoutMs ?? 2_000;
  const socketTimeout = options.socketTimeoutMs ?? 2_000;
  const retryInitialDelay = options.retryInitialDelayMs ?? DEFAULT_RETRY_INITIAL_DELAY_MS;
  const retryMaxDelay = options.retryMaxDelayMs ?? DEFAULT_RETRY_MAX_DELAY_MS;
  const reconnectStrategy = (retries: number): number => Math.min(retryInitialDelay * 2 ** Math.max(0, retries - 1), retryMaxDelay);
  const socketSecurity = redisTlsOptions(options);

  if (clusterEnabled) {
    const client = optionalRedis.createCluster({
      rootNodes: addresses.map(({ host, port }) => ({ url: `${options.sslEnabled ? 'rediss' : 'redis'}://${host}:${port}` })),
      defaults: {
        ...(options.username === undefined ? {} : { username: options.username }),
        ...(options.password === undefined ? {} : { password: options.password }),
        socket: {
          connectTimeout,
          socketTimeout,
          reconnectStrategy,
          ...(options.sslEnabled ? { tls: true as const, ...socketSecurity } : {}),
        },
      },
    });
    client.on('error', (error) => options.onError?.(error));
    return {
      connect: () => client.connect(),
      xAdd: (stream, fields) => client.xAdd(stream, '*', { ...fields }),
      infoMemory: async () => String(await client.sendCommand(undefined, false, ['INFO', 'memory'])),
      waitForReplica: async (timeoutMs) => Number(await client.sendCommand(undefined, false, ['WAIT', '1', String(timeoutMs)])),
      destroy: () => client.destroy(),
    };
  }

  const { host, port } = addresses[0]!;
  const client = optionalRedis.createClient({
    name: 'debezium:redis:sink',
    ...(options.username === undefined ? {} : { username: options.username }),
    ...(options.password === undefined ? {} : { password: options.password }),
    database,
    socket: {
      host,
      port,
      connectTimeout,
      socketTimeout,
      reconnectStrategy,
      ...(options.sslEnabled ? { tls: true as const, ...socketSecurity } : {}),
    },
  });
  client.on('error', (error) => options.onError?.(error));
  return {
    connect: () => client.connect(),
    xAdd: (stream, fields) => client.xAdd(stream, '*', { ...fields }),
    infoMemory: async () => String(await client.sendCommand(['INFO', 'memory'])),
    waitForReplica: async (timeoutMs) => Number(await client.sendCommand(['WAIT', '1', String(timeoutMs)])),
    destroy: () => client.destroy(),
  };
}

function redisTlsOptions(options: RedisServerSinkOptions): Record<string, unknown> {
  const tls: Record<string, unknown> = {};
  if (options.sslTruststorePath !== undefined) tls['ca'] = readFileSync(options.sslTruststorePath);
  if (options.sslKeystorePath !== undefined) {
    const keyStore = readFileSync(options.sslKeystorePath);
    const type = options.sslKeystoreType?.toUpperCase() ?? 'JKS';
    if (type === 'PKCS12' || type === 'PKCS#12' || type === 'P12' || type === 'PFX') {
      tls['pfx'] = keyStore;
      if (options.sslKeystorePassword !== undefined) tls['passphrase'] = options.sslKeystorePassword;
    } else {
      tls['cert'] = keyStore;
      tls['key'] = keyStore;
    }
  }
  if (options.sslHostnameVerificationEnabled === false) {
    tls['checkServerIdentity'] = () => undefined;
  }
  return tls;
}

function parseAddresses(value: string): readonly { readonly host: string; readonly port: number }[] {
  const addresses = value.split(',').map((part) => part.trim());
  if (addresses.length === 0) throw new ConnectDataError('Redis address must contain a host and port');
  return Object.freeze(addresses.map((address) => {
    const match = /^([\w.-]+):(\d{1,5})$/.exec(address);
    if (match === null) throw new ConnectDataError(`Invalid Redis host:port address '${address}'`);
    const port = Number(match[2]);
    if (port < 1 || port > 65_535) throw new ConnectDataError(`Redis port in '${address}' must be between 1 and 65535`);
    return Object.freeze({ host: match[1]!, port });
  }));
}

function destinationOf(record: RedisServerRecord): string {
  const destination = record instanceof EngineChangeEvent ? record.destination : record.topic;
  if (destination === null || destination.length === 0) throw new ConnectDataError('Redis output requires each source record to have a destination');
  return destination;
}

function headersOf(record: RedisServerRecord): readonly RecordHeader[] | readonly { readonly key: string; readonly value: unknown }[] {
  return record instanceof EngineChangeEvent ? record.headers : record.headers;
}

function getRecordSize(stream: string, fields: Readonly<Record<string, string>>): number {
  let size = Buffer.byteLength(stream, 'utf8');
  for (const [key, value] of Object.entries(fields)) {
    size += Buffer.byteLength(key, 'utf8') + Buffer.byteLength(value, 'utf8');
  }
  return size;
}

function asString(value: unknown): string {
  if (typeof value === 'string') return value;
  if (value instanceof Uint8Array) return Buffer.from(value).toString('utf8');
  if (value === null || value === undefined) return '';
  if (typeof value === 'object') return JSON.stringify(value);
  return String(value);
}

function configString(value: unknown, name: string, required = false): string | undefined {
  if (value === undefined || value === null || value === '') {
    if (required) throw new ConnectDataError(`${name} is required`);
    return undefined;
  }
  if (typeof value !== 'string') throw new ConnectDataError(`${name} must be a string`);
  return value;
}

function configBoolean(value: unknown, defaultValue: boolean, name: string): boolean {
  if (value === undefined || value === null || value === '') return defaultValue;
  if (typeof value === 'boolean') return value;
  if (typeof value === 'string') {
    if (value.toLowerCase() === 'true') return true;
    if (value.toLowerCase() === 'false') return false;
  }
  throw new ConnectDataError(`${name} must be a boolean`);
}

function configInteger(value: unknown, defaultValue: number, name: string): number {
  const result = value === undefined || value === null || value === '' ? defaultValue : Number(value);
  return nonNegativeInteger(result, name);
}

function configEnum<const Values extends readonly string[]>(
  value: unknown,
  allowed: Values,
  defaultValue: Values[number],
  name: string,
): Values[number] {
  const result = value === undefined || value === null || value === '' ? defaultValue : value;
  if (typeof result !== 'string' || !allowed.includes(result)) {
    throw new ConnectDataError(`${name} must be one of ${allowed.join(', ')}`);
  }
  return result;
}

function positiveInteger(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value <= 0) throw new ConnectDataError(`${name} must be a positive safe integer`);
  return value;
}

function nonNegativeInteger(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value < 0) throw new ConnectDataError(`${name} must be a non-negative safe integer`);
  return value;
}

function delay(milliseconds: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}
