/// <reference lib="esnext.disposable" preserve="true" />
import { readFileSync } from 'node:fs';
import { optionalDependency } from '../core/optional-dependency.js';
import type { NatsConnection, TlsOptions } from '@nats-io/nats-core';
import type { JetStreamClient, JetStreamManager } from '@nats-io/jetstream';
import type { NodeConnectionOptions } from '@nats-io/transport-node';
import type { ConnectorConfig } from '../connect/connector.js';
import { ConnectDataError } from '../connect/data.js';
import { EngineChangeEvent, engineFormatSelectionFromConfig, type EngineFormatSelection, type EngineSerializationFormat } from '../engine/record-format.js';
import { SourceRecord, type RecordHeader } from '../connect/record.js';
import type { DebeziumServerBatchAcknowledger, DebeziumServerSink } from './debezium-server.js';

const optionalNatsIoNatsCore = optionalDependency<typeof import('@nats-io/nats-core')>('@nats-io/nats-core');
const optionalNatsIoJetstream = optionalDependency<typeof import('@nats-io/jetstream')>('@nats-io/jetstream');
const optionalNatsIoTransportNode = optionalDependency<typeof import('@nats-io/transport-node')>('@nats-io/transport-node');

export type NatsJetStreamServerRecord = SourceRecord | EngineChangeEvent;

export interface NatsStreamConfiguration {
  readonly name: string;
  readonly subjects: readonly string[];
  readonly storage: 'memory' | 'file';
  readonly description: string;
}

export interface NatsJetStreamClient {
  connect(): Promise<void>;
  createStream(configuration: NatsStreamConfiguration): Promise<void>;
  publish(subject: string, data: Uint8Array, headers: Readonly<Record<string, string>>, timeoutMs: number): Promise<void>;
  close(): Promise<void>;
}

export interface NatsJetStreamSinkOptions {
  readonly url?: string;
  readonly streamName?: string;
  readonly createStream?: boolean;
  readonly subjects?: readonly string[];
  readonly storage?: 'memory' | 'file';
  readonly jwt?: string;
  readonly seed?: string;
  readonly user?: string;
  readonly password?: string;
  readonly tlsKeyStorePath?: string;
  readonly tlsKeyStorePassword?: string;
  readonly tlsPassword?: string;
  readonly asyncEnabled?: boolean;
  readonly asyncTimeoutMs?: number;
  readonly syncRetries?: number;
  readonly syncRetryIntervalMs?: number;
  readonly syncRetryMaxIntervalMs?: number;
  readonly syncRetryBackoffMultiplier?: number;
  readonly format?: EngineSerializationFormat;
  readonly subjectMapper?: (destination: string) => string;
  readonly client?: NatsJetStreamClient;
}

const DEFAULT_STREAM_NAME = 'DebeziumStream';
const DEFAULT_SUBJECTS = ['*.*.*'];
const DEFAULT_ASYNC_TIMEOUT_MS = 5_000;
const DEFAULT_SYNC_RETRIES = 5;
const DEFAULT_SYNC_RETRY_INTERVAL_MS = 1_000;
const DEFAULT_SYNC_RETRY_MAX_INTERVAL_MS = 60_000;
const DEFAULT_SYNC_RETRY_BACKOFF_MULTIPLIER = 2;
const NON_RETRYABLE_API_CODES = new Set([10059, 10003, 10039, 10076]);
const RETRYABLE_API_CODES = new Set([10008, 10023, 10077, 10167, 10122]);

/** Publishes Debezium Server events to acknowledged NATS JetStream subjects. */
export class NatsJetStreamServerSink implements DebeziumServerSink<NatsJetStreamServerRecord> {
  private readonly client: NatsJetStreamClient;
  private readonly streamName: string;
  private readonly createStream: boolean;
  private readonly subjects: readonly string[];
  private readonly storage: 'memory' | 'file';
  private readonly asyncEnabled: boolean;
  private readonly asyncTimeoutMs: number;
  private readonly syncRetries: number;
  private readonly syncRetryIntervalMs: number;
  private readonly syncRetryMaxIntervalMs: number;
  private readonly syncRetryBackoffMultiplier: number;
  private readonly format: EngineSerializationFormat;
  private readonly subjectMapper: (destination: string) => string;
  private started = false;
  private closed = false;

  static fromConfig(config: ConnectorConfig): NatsJetStreamServerSink {
    const prefix = 'debezium.sink.nats-jetstream.';
    const url = configString(config[prefix + 'url'], prefix + 'url', true)!;
    const storage = configString(config[prefix + 'storage'], prefix + 'storage') ?? 'memory';
    const subjects = (configString(config[prefix + 'subjects'], prefix + 'subjects') ?? DEFAULT_SUBJECTS.join(','))
      .split(',').map((subject) => subject.trim()).filter((subject) => subject.length > 0);
    const streamName = configString(config[prefix + 'stream-name'], prefix + 'stream-name') ?? DEFAULT_STREAM_NAME;
    const jwt = configString(config[prefix + 'auth.jwt'], prefix + 'auth.jwt');
    const seed = configString(config[prefix + 'auth.seed'], prefix + 'auth.seed');
    const user = configString(config[prefix + 'auth.user'], prefix + 'auth.user');
    const password = configString(config[prefix + 'auth.password'], prefix + 'auth.password');
    const tlsKeyStorePath = configString(config[prefix + 'auth.tls.keystore'], prefix + 'auth.tls.keystore');
    const tlsKeyStorePassword = configString(config[prefix + 'auth.tls.keystore.password'], prefix + 'auth.tls.keystore.password');
    const tlsPassword = configString(config[prefix + 'auth.tls.password'], prefix + 'auth.tls.password');
    const format = engineFormatSelectionFromConfig(config)?.value ?? 'json';

    return new NatsJetStreamServerSink({
      url,
      streamName,
      createStream: configBoolean(config[prefix + 'create-stream'], false, prefix + 'create-stream'),
      subjects,
      storage: storage === 'file' ? 'file' : 'memory',
      ...(jwt === undefined ? {} : { jwt }),
      ...(seed === undefined ? {} : { seed }),
      ...(user === undefined ? {} : { user }),
      ...(password === undefined ? {} : { password }),
      ...(tlsKeyStorePath === undefined ? {} : { tlsKeyStorePath }),
      ...(tlsKeyStorePassword === undefined ? {} : { tlsKeyStorePassword }),
      ...(tlsPassword === undefined ? {} : { tlsPassword }),
      asyncEnabled: configBoolean(config[prefix + 'async.enabled'], true, prefix + 'async.enabled'),
      asyncTimeoutMs: configInteger(config[prefix + 'async.timeout.ms'], DEFAULT_ASYNC_TIMEOUT_MS, prefix + 'async.timeout.ms'),
      syncRetries: configInteger(config[prefix + 'sync.retries'], DEFAULT_SYNC_RETRIES, prefix + 'sync.retries'),
      syncRetryIntervalMs: configInteger(config[prefix + 'sync.retry.interval.ms'], DEFAULT_SYNC_RETRY_INTERVAL_MS, prefix + 'sync.retry.interval.ms'),
      syncRetryMaxIntervalMs: configInteger(config[prefix + 'sync.retry.max.interval.ms'], DEFAULT_SYNC_RETRY_MAX_INTERVAL_MS, prefix + 'sync.retry.max.interval.ms'),
      syncRetryBackoffMultiplier: configNumber(config[prefix + 'sync.retry.backoff.multiplier'], DEFAULT_SYNC_RETRY_BACKOFF_MULTIPLIER, prefix + 'sync.retry.backoff.multiplier'),
      format,
    });
  }

  constructor(options: NatsJetStreamSinkOptions) {
    this.streamName = options.streamName ?? DEFAULT_STREAM_NAME;
    this.createStream = options.createStream ?? false;
    this.subjects = Object.freeze([...(options.subjects ?? DEFAULT_SUBJECTS)]);
    this.storage = options.storage ?? 'memory';
    this.asyncEnabled = options.asyncEnabled ?? true;
    this.asyncTimeoutMs = positiveInteger(options.asyncTimeoutMs ?? DEFAULT_ASYNC_TIMEOUT_MS, 'asyncTimeoutMs');
    this.syncRetries = nonNegativeInteger(options.syncRetries ?? DEFAULT_SYNC_RETRIES, 'syncRetries');
    this.syncRetryIntervalMs = nonNegativeInteger(options.syncRetryIntervalMs ?? DEFAULT_SYNC_RETRY_INTERVAL_MS, 'syncRetryIntervalMs');
    this.syncRetryMaxIntervalMs = nonNegativeInteger(options.syncRetryMaxIntervalMs ?? DEFAULT_SYNC_RETRY_MAX_INTERVAL_MS, 'syncRetryMaxIntervalMs');
    this.syncRetryBackoffMultiplier = positiveNumber(
      options.syncRetryBackoffMultiplier ?? DEFAULT_SYNC_RETRY_BACKOFF_MULTIPLIER,
      'syncRetryBackoffMultiplier',
    );
    if (this.syncRetryIntervalMs > this.syncRetryMaxIntervalMs) {
      throw new ConnectDataError('syncRetryIntervalMs must not exceed syncRetryMaxIntervalMs');
    }
    this.format = options.format ?? 'json';
    this.subjectMapper = options.subjectMapper ?? ((destination) => destination);
    this.client = options.client ?? createNatsJetStreamClient(options);
  }

  engineFormatSelection(): EngineFormatSelection {
    if (this.format === 'connect') return { value: 'connect' };
    return { key: 'json', value: this.format, header: 'json' };
  }

  async start(): Promise<void> {
    if (this.closed) throw new ConnectDataError('NATS JetStream sink is closed');
    if (this.started) throw new ConnectDataError('NATS JetStream sink has already started');
    await this.client.connect();
    if (this.createStream) {
      await this.client.createStream({
        name: this.streamName,
        subjects: this.subjects,
        storage: this.storage,
        description: 'The Debezium stream contains change events.',
      });
    }
    this.started = true;
  }

  async writeBatch(
    records: readonly NatsJetStreamServerRecord[],
    acknowledgeRecord?: DebeziumServerBatchAcknowledger<NatsJetStreamServerRecord>,
  ): Promise<void> {
    if (this.closed) throw new ConnectDataError('NATS JetStream sink is closed');
    if (!this.started) throw new ConnectDataError('NATS JetStream sink has not started');
    if (this.asyncEnabled) {
      await this.writeBatchAsync(records, acknowledgeRecord);
    } else {
      await this.writeBatchSync(records, acknowledgeRecord);
    }
  }

  supportsTombstoneEvents(): boolean {
    return true;
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    this.started = false;
    await this.client.close();
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  private async writeBatchAsync(
    records: readonly NatsJetStreamServerRecord[],
    acknowledgeRecord: DebeziumServerBatchAcknowledger<NatsJetStreamServerRecord> | undefined,
  ): Promise<void> {
    const futures = records.flatMap((record) => {
      const value = valueOf(record);
      if (value === null || value === undefined) return [];
      return [this.client.publish(
        this.subjectOf(record),
        dataBytes(value),
        serializedHeaders(record),
        this.asyncTimeoutMs,
      )];
    });
    const results = await Promise.allSettled(futures);
    const failures = results.filter((result): result is PromiseRejectedResult => result.status === 'rejected');
    if (failures.length > 0) {
      throw new ConnectDataError(`NATS JetStream did not acknowledge ${failures.length} message(s) in the batch`, {
        cause: new AggregateError(failures.map((result) => result.reason), 'NATS JetStream publish failed'),
      });
    }
    for (const record of records) acknowledgeRecord?.(record);
  }

  private async writeBatchSync(
    records: readonly NatsJetStreamServerRecord[],
    acknowledgeRecord: DebeziumServerBatchAcknowledger<NatsJetStreamServerRecord> | undefined,
  ): Promise<void> {
    for (const record of records) {
      const value = valueOf(record);
      if (value === null || value === undefined) {
        acknowledgeRecord?.(record);
        continue;
      }
      await this.publishWithRetry(
        this.subjectOf(record),
        dataBytes(value),
        serializedHeaders(record),
      );
      acknowledgeRecord?.(record);
    }
  }

  private async publishWithRetry(subject: string, data: Uint8Array, messageHeaders: Readonly<Record<string, string>>): Promise<void> {
    let intervalMs = this.syncRetryIntervalMs;
    let attempts = 0;
    while (true) {
      try {
        await this.client.publish(subject, data, messageHeaders, this.asyncTimeoutMs);
        return;
      } catch (error) {
        attempts++;
        if (!isRetryableNatsError(error)) {
          throw new ConnectDataError(`NATS JetStream rejected a publish to '${subject}'`, { cause: error });
        }
        if (attempts >= this.syncRetries) {
          throw new ConnectDataError(`Exceeded ${this.syncRetries} NATS JetStream publish attempts for '${subject}'`, { cause: error });
        }
        await delay(intervalMs);
        intervalMs = Math.min(intervalMs * this.syncRetryBackoffMultiplier, this.syncRetryMaxIntervalMs);
      }
    }
  }

  private subjectOf(record: NatsJetStreamServerRecord): string {
    const destination = destinationOf(record);
    const subject = this.subjectMapper(destination);
    if (subject.length === 0) throw new ConnectDataError('NATS subject mapper returned an empty subject');
    return subject;
  }
}

function createNatsJetStreamClient(options: NatsJetStreamSinkOptions): NatsJetStreamClient {
  if (options.url === undefined || options.url.trim().length === 0) {
    throw new ConnectDataError('NATS JetStream url is required when no client is supplied');
  }
  let connection: NatsConnection | undefined;
  let jetStream: JetStreamClient | undefined;
  let manager: JetStreamManager | undefined;
  return {
    async connect() {
      const jwt = options.jwt;
      const seed = options.seed;
      const hasJwtAuth = jwt !== undefined && seed !== undefined;
      const hasUserAuth = options.user !== undefined && options.password !== undefined;
      const tls = hasJwtAuth || hasUserAuth ? undefined : natsTlsOptions(options);
      const connectionOptions: NodeConnectionOptions = {
        servers: options.url!.split(',').map((server) => server.trim()).filter((server) => server.length > 0),
        reconnect: false,
        ...(hasJwtAuth ? { authenticator: optionalNatsIoNatsCore.jwtAuthenticator(jwt, Buffer.from(seed!)) } : {}),
        ...(!hasJwtAuth && hasUserAuth ? { user: options.user!, pass: options.password! } : {}),
        ...(tls === undefined ? {} : { tls }),
      };
      connection = await optionalNatsIoTransportNode.connect(connectionOptions);
      jetStream = optionalNatsIoJetstream.jetstream(connection);
      if (options.createStream) manager = await optionalNatsIoJetstream.jetstreamManager(connection);
    },
    async createStream(configuration) {
      if (manager === undefined) throw new ConnectDataError('NATS JetStream stream manager is not available');
      await manager.streams.add({
        name: configuration.name,
        subjects: [...configuration.subjects],
        description: configuration.description,
        storage: configuration.storage === 'file' ? optionalNatsIoJetstream.StorageType.File : optionalNatsIoJetstream.StorageType.Memory,
      });
    },
    async publish(subject, data, messageHeaders, timeoutMs) {
      if (jetStream === undefined) throw new ConnectDataError('NATS JetStream client is not connected');
      const headersValue = optionalNatsIoNatsCore.headers();
      for (const [key, value] of Object.entries(messageHeaders)) headersValue.append(key, value);
      await jetStream.publish(subject, data, {
        timeout: timeoutMs,
        ...(Object.keys(messageHeaders).length === 0 ? {} : { headers: headersValue }),
      });
    },
    async close() {
      jetStream = undefined;
      manager = undefined;
      const current = connection;
      connection = undefined;
      if (current !== undefined && !current.isClosed()) await current.close();
    },
  };
}

function natsTlsOptions(options: NatsJetStreamSinkOptions): NodeConnectionOptions['tls'] | undefined {
  if (options.tlsKeyStorePath === undefined || options.tlsKeyStorePassword === undefined || options.tlsPassword === undefined) {
    return undefined;
  }
  const keyStore = readFileSync(options.tlsKeyStorePath, 'utf8');
  const tls: TlsOptions & { passphrase?: string } = {
    ca: keyStore,
    cert: keyStore,
    key: keyStore,
    passphrase: options.tlsPassword,
  };
  return tls as NodeConnectionOptions['tls'];
}

function destinationOf(record: NatsJetStreamServerRecord): string {
  const destination = record instanceof EngineChangeEvent ? record.destination : record.topic;
  if (destination === null || destination.length === 0) throw new ConnectDataError('NATS output requires each source record to have a destination');
  return destination;
}

function valueOf(record: NatsJetStreamServerRecord): unknown {
  return record instanceof EngineChangeEvent ? record.value : record.value;
}

function dataBytes(value: unknown): Uint8Array {
  if (typeof value === 'string') return Buffer.from(value, 'utf8');
  if (value instanceof Uint8Array) return value;
  throw new ConnectDataError('NATS JetStream requires serialized string or byte-array values; select an Engine format');
}

function serializedHeaders(record: NatsJetStreamServerRecord): Readonly<Record<string, string>> {
  const headers: Record<string, string> = {};
  const recordHeaders: readonly RecordHeader[] | readonly { readonly key: string; readonly value: unknown }[] =
    record instanceof EngineChangeEvent ? record.headers : record.headers;
  for (const header of recordHeaders) {
    if (header.value === null || header.value === undefined) continue;
    if (typeof header.value !== 'string') {
      throw new ConnectDataError(`NATS header '${header.key}' must be serialized as a string`);
    }
    headers[header.key] = header.value;
  }
  return Object.freeze(headers);
}

function isRetryableNatsError(error: unknown): boolean {
  if (error instanceof optionalNatsIoJetstream.JetStreamApiError) {
    const apiError = error.apiError();
    if (NON_RETRYABLE_API_CODES.has(apiError.err_code)) return false;
    if (RETRYABLE_API_CODES.has(apiError.err_code)) return true;
    return apiError.code > 500;
  }
  return true;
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

function configNumber(value: unknown, defaultValue: number, name: string): number {
  const result = value === undefined || value === null || value === '' ? defaultValue : Number(value);
  if (!Number.isFinite(result)) throw new ConnectDataError(`${name} must be a finite number`);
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

function positiveNumber(value: number, name: string): number {
  if (!Number.isFinite(value) || value <= 0) throw new ConnectDataError(`${name} must be a positive finite number`);
  return value;
}

function delay(milliseconds: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}
