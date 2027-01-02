/// <reference lib="esnext.disposable" preserve="true" />
import { optionalDependency } from '../core/optional-dependency.js';
import type { ConnectorConfig } from '../connect/connector.js';
import { ConnectDataError } from '../connect/data.js';
import { SourceRecord } from '../connect/record.js';
import {
  EngineChangeEvent,
  engineFormatSelectionFromConfig,
  type EngineFormatSelection,
  type EngineSerializationFormat,
} from '../engine/record-format.js';
import type { DebeziumServerBatchAcknowledger, DebeziumServerSink } from './debezium-server.js';

const optionalGoogleCloudPubsub = optionalDependency<typeof import('@google-cloud/pubsub')>('@google-cloud/pubsub');

export type PubSubServerRecord = SourceRecord | EngineChangeEvent;

export interface PubSubServerPublisher {
  publishMessage(message: { readonly data: Buffer; readonly attributes?: Readonly<Record<string, string>>; readonly orderingKey?: string }): Promise<string>;
}

/** Topic configuration passed by the sink to a publisher. */
export interface PubSubServerPublishOptions {
  readonly messageOrdering: boolean;
  readonly batching: {
    readonly maxMilliseconds: number;
    readonly maxMessages: number;
    readonly maxBytes: number;
  };
  readonly flowControlOptions?: {
    readonly maxOutstandingMessages: number;
    readonly maxOutstandingBytes: number;
  };
  readonly gaxOpts: {
    readonly retry: {
      readonly backoffSettings: {
        readonly initialRetryDelayMillis: number;
        readonly retryDelayMultiplier: number;
        readonly maxRetryDelayMillis: number;
        readonly initialRpcTimeoutMillis: number;
        readonly rpcTimeoutMultiplier: number;
        readonly maxRpcTimeoutMillis: number;
        readonly totalTimeoutMillis: number;
      };
    };
  };
}

export interface PubSubServerClient {
  topic(name: string, options: PubSubServerPublishOptions): PubSubServerPublisher;
  close(): Promise<void>;
}

export interface PubSubServerSinkOptions {
  readonly projectId?: string;
  readonly address?: string;
  readonly region?: string;
  readonly orderingEnabled?: boolean;
  readonly orderingKey?: string;
  readonly nullKey?: string;
  readonly batchDelayThresholdMs?: number;
  readonly batchElementCountThreshold?: number;
  readonly batchRequestByteThreshold?: number;
  readonly flowControlEnabled?: boolean;
  readonly flowControlMaxOutstandingMessages?: number;
  readonly flowControlMaxOutstandingBytes?: number;
  readonly retryTotalTimeoutMs?: number;
  readonly retryMaxRpcTimeoutMs?: number;
  readonly retryInitialDelayMs?: number;
  readonly retryDelayMultiplier?: number;
  readonly retryMaxDelayMs?: number;
  readonly retryInitialRpcTimeoutMs?: number;
  readonly retryRpcTimeoutMultiplier?: number;
  readonly waitMessageDeliveryTimeoutMs?: number;
  readonly channelShutdownTimeoutMs?: number;
  readonly headerSchemasEnabled?: boolean;
  readonly format?: EngineSerializationFormat;
  readonly topicNameMapper?: (destination: string) => string;
  readonly client?: PubSubServerClient;
}

const DEFAULT_ORDERING_ENABLED = true;
const DEFAULT_NULL_KEY = 'default';
const DEFAULT_BATCH_DELAY_THRESHOLD_MS = 100;
const DEFAULT_BATCH_ELEMENT_COUNT_THRESHOLD = 100;
const DEFAULT_BATCH_REQUEST_BYTE_THRESHOLD = 9_500_000;
const DEFAULT_MAX_OUTSTANDING = Number.MAX_SAFE_INTEGER;
const DEFAULT_RETRY_TOTAL_TIMEOUT_MS = 60_000;
const DEFAULT_RETRY_MAX_RPC_TIMEOUT_MS = 10_000;
const DEFAULT_RETRY_INITIAL_DELAY_MS = 5;
const DEFAULT_RETRY_DELAY_MULTIPLIER = 2;
const DEFAULT_RETRY_MAX_DELAY_MS = 2_147_483_647;
const DEFAULT_RETRY_INITIAL_RPC_TIMEOUT_MS = 10_000;
const DEFAULT_RETRY_RPC_TIMEOUT_MULTIPLIER = 2;
const DEFAULT_WAIT_MESSAGE_DELIVERY_TIMEOUT_MS = 30_000;
const DEFAULT_CHANNEL_SHUTDOWN_TIMEOUT_MS = 30_000;

/** Publishes Debezium Server events to Google Cloud Pub/Sub topics. */
export class PubSubServerSink implements DebeziumServerSink<PubSubServerRecord> {
  private readonly client: PubSubServerClient;
  private readonly orderingEnabled: boolean;
  private readonly orderingKey: string | undefined;
  private readonly nullKey: string;
  private readonly batchDelayThresholdMs: number;
  private readonly batchElementCountThreshold: number;
  private readonly batchRequestByteThreshold: number;
  private readonly flowControlEnabled: boolean;
  private readonly flowControlMaxOutstandingMessages: number;
  private readonly flowControlMaxOutstandingBytes: number;
  private readonly retryTotalTimeoutMs: number;
  private readonly retryMaxRpcTimeoutMs: number;
  private readonly retryInitialDelayMs: number;
  private readonly retryDelayMultiplier: number;
  private readonly retryMaxDelayMs: number;
  private readonly retryInitialRpcTimeoutMs: number;
  private readonly retryRpcTimeoutMultiplier: number;
  private readonly waitMessageDeliveryTimeoutMs: number;
  private readonly channelShutdownTimeoutMs: number;
  private readonly headerSchemasEnabled: boolean;
  private readonly format: EngineSerializationFormat;
  private readonly topicNameMapper: (destination: string) => string;
  private readonly publishers = new Map<string, PubSubServerPublisher>();
  private started = false;
  private closed = false;

  static fromConfig(config: ConnectorConfig): PubSubServerSink {
    const prefix = 'debezium.sink.pubsub.';
    const address = configString(config[prefix + 'address'], prefix + 'address');
    const region = configString(config[prefix + 'region'], prefix + 'region');
    const orderingKey = configString(config[prefix + 'ordering.key'], prefix + 'ordering.key', true);
    const headerSchemasEnabled = configBoolean(
      config['debezium.format.header.schemas.enable'] ?? config['debezium.format.schemas.enable'],
      true,
      'debezium.format.header.schemas.enable',
    );
    return new PubSubServerSink({
      ...(configString(config[prefix + 'project.id'], prefix + 'project.id') === undefined ? {} : {
        projectId: configString(config[prefix + 'project.id'], prefix + 'project.id')!,
      }),
      ...(address === undefined ? {} : { address }),
      ...(region === undefined ? {} : { region }),
      orderingEnabled: configBoolean(config[prefix + 'ordering.enabled'], DEFAULT_ORDERING_ENABLED, prefix + 'ordering.enabled'),
      ...(orderingKey === undefined ? {} : { orderingKey }),
      nullKey: configString(config[prefix + 'null.key'], prefix + 'null.key') ?? DEFAULT_NULL_KEY,
      batchDelayThresholdMs: configInteger(config[prefix + 'batch.delay.threshold.ms'], DEFAULT_BATCH_DELAY_THRESHOLD_MS, prefix + 'batch.delay.threshold.ms'),
      batchElementCountThreshold: configLongInteger(config[prefix + 'batch.element.count.threshold'], DEFAULT_BATCH_ELEMENT_COUNT_THRESHOLD, prefix + 'batch.element.count.threshold'),
      batchRequestByteThreshold: configLongInteger(config[prefix + 'batch.request.byte.threshold'], DEFAULT_BATCH_REQUEST_BYTE_THRESHOLD, prefix + 'batch.request.byte.threshold'),
      flowControlEnabled: configBoolean(config[prefix + 'flowcontrol.enabled'], false, prefix + 'flowcontrol.enabled'),
      flowControlMaxOutstandingMessages: configLongInteger(config[prefix + 'flowcontrol.max.outstanding.messages'], DEFAULT_MAX_OUTSTANDING, prefix + 'flowcontrol.max.outstanding.messages'),
      flowControlMaxOutstandingBytes: configLongInteger(config[prefix + 'flowcontrol.max.outstanding.bytes'], DEFAULT_MAX_OUTSTANDING, prefix + 'flowcontrol.max.outstanding.bytes'),
      retryTotalTimeoutMs: configInteger(config[prefix + 'retry.total.timeout.ms'], DEFAULT_RETRY_TOTAL_TIMEOUT_MS, prefix + 'retry.total.timeout.ms'),
      retryMaxRpcTimeoutMs: configInteger(config[prefix + 'retry.max.rpc.timeout.ms'], DEFAULT_RETRY_MAX_RPC_TIMEOUT_MS, prefix + 'retry.max.rpc.timeout.ms'),
      retryInitialDelayMs: configInteger(config[prefix + 'retry.initial.delay.ms'], DEFAULT_RETRY_INITIAL_DELAY_MS, prefix + 'retry.initial.delay.ms', true),
      retryDelayMultiplier: configNumber(config[prefix + 'retry.delay.multiplier'], DEFAULT_RETRY_DELAY_MULTIPLIER, prefix + 'retry.delay.multiplier'),
      retryMaxDelayMs: configLongInteger(config[prefix + 'retry.max.delay.ms'], DEFAULT_RETRY_MAX_DELAY_MS, prefix + 'retry.max.delay.ms'),
      retryInitialRpcTimeoutMs: configInteger(config[prefix + 'retry.initial.rpc.timeout.ms'], DEFAULT_RETRY_INITIAL_RPC_TIMEOUT_MS, prefix + 'retry.initial.rpc.timeout.ms'),
      retryRpcTimeoutMultiplier: configNumber(config[prefix + 'retry.rpc.timeout.multiplier'], DEFAULT_RETRY_RPC_TIMEOUT_MULTIPLIER, prefix + 'retry.rpc.timeout.multiplier'),
      waitMessageDeliveryTimeoutMs: configInteger(config[prefix + 'wait.message.delivery.timeout.ms'], DEFAULT_WAIT_MESSAGE_DELIVERY_TIMEOUT_MS, prefix + 'wait.message.delivery.timeout.ms'),
      channelShutdownTimeoutMs: configInteger(config[prefix + 'channel.shutdown.timeout.ms'], DEFAULT_CHANNEL_SHUTDOWN_TIMEOUT_MS, prefix + 'channel.shutdown.timeout.ms'),
      headerSchemasEnabled,
      format: engineFormatSelectionFromConfig(config)?.value ?? 'json',
    });
  }

  constructor(options: PubSubServerSinkOptions = {}) {
    if (options.address !== undefined && options.address.trim().length === 0) {
      throw new ConnectDataError('Pub/Sub address must be a non-empty string');
    }
    if (options.region !== undefined && options.region.trim().length === 0) {
      throw new ConnectDataError('Pub/Sub region must be a non-empty string');
    }
    this.orderingEnabled = options.orderingEnabled ?? DEFAULT_ORDERING_ENABLED;
    this.orderingKey = options.orderingKey;
    this.nullKey = options.nullKey ?? DEFAULT_NULL_KEY;
    this.batchDelayThresholdMs = positiveInteger(options.batchDelayThresholdMs ?? DEFAULT_BATCH_DELAY_THRESHOLD_MS, 'batchDelayThresholdMs');
    this.batchElementCountThreshold = positiveInteger(options.batchElementCountThreshold ?? DEFAULT_BATCH_ELEMENT_COUNT_THRESHOLD, 'batchElementCountThreshold');
    this.batchRequestByteThreshold = positiveInteger(options.batchRequestByteThreshold ?? DEFAULT_BATCH_REQUEST_BYTE_THRESHOLD, 'batchRequestByteThreshold');
    this.flowControlEnabled = options.flowControlEnabled ?? false;
    this.flowControlMaxOutstandingMessages = positiveInteger(options.flowControlMaxOutstandingMessages ?? DEFAULT_MAX_OUTSTANDING, 'flowControlMaxOutstandingMessages');
    this.flowControlMaxOutstandingBytes = positiveInteger(options.flowControlMaxOutstandingBytes ?? DEFAULT_MAX_OUTSTANDING, 'flowControlMaxOutstandingBytes');
    this.retryTotalTimeoutMs = positiveInteger(options.retryTotalTimeoutMs ?? DEFAULT_RETRY_TOTAL_TIMEOUT_MS, 'retryTotalTimeoutMs');
    this.retryMaxRpcTimeoutMs = positiveInteger(options.retryMaxRpcTimeoutMs ?? DEFAULT_RETRY_MAX_RPC_TIMEOUT_MS, 'retryMaxRpcTimeoutMs');
    this.retryInitialDelayMs = positiveInteger(options.retryInitialDelayMs ?? DEFAULT_RETRY_INITIAL_DELAY_MS, 'retryInitialDelayMs', true);
    this.retryDelayMultiplier = positiveNumber(options.retryDelayMultiplier ?? DEFAULT_RETRY_DELAY_MULTIPLIER, 'retryDelayMultiplier');
    this.retryMaxDelayMs = positiveInteger(options.retryMaxDelayMs ?? DEFAULT_RETRY_MAX_DELAY_MS, 'retryMaxDelayMs');
    this.retryInitialRpcTimeoutMs = positiveInteger(options.retryInitialRpcTimeoutMs ?? DEFAULT_RETRY_INITIAL_RPC_TIMEOUT_MS, 'retryInitialRpcTimeoutMs');
    this.retryRpcTimeoutMultiplier = positiveNumber(options.retryRpcTimeoutMultiplier ?? DEFAULT_RETRY_RPC_TIMEOUT_MULTIPLIER, 'retryRpcTimeoutMultiplier');
    this.waitMessageDeliveryTimeoutMs = positiveInteger(options.waitMessageDeliveryTimeoutMs ?? DEFAULT_WAIT_MESSAGE_DELIVERY_TIMEOUT_MS, 'waitMessageDeliveryTimeoutMs');
    this.channelShutdownTimeoutMs = positiveInteger(options.channelShutdownTimeoutMs ?? DEFAULT_CHANNEL_SHUTDOWN_TIMEOUT_MS, 'channelShutdownTimeoutMs');
    this.headerSchemasEnabled = options.headerSchemasEnabled ?? true;
    this.format = options.format ?? 'json';
    this.topicNameMapper = options.topicNameMapper ?? ((destination) => destination);
    this.client = options.client ?? createPubSubClient(options);
  }

  engineFormatSelection(): EngineFormatSelection {
    if (this.format === 'connect') return { value: 'connect' };
    return { key: 'json', value: this.format, header: 'json' };
  }

  start(): void {
    if (this.closed) throw new ConnectDataError('Pub/Sub server sink is closed');
    if (this.started) throw new ConnectDataError('Pub/Sub server sink has already started');
    this.started = true;
  }

  async writeBatch(
    records: readonly PubSubServerRecord[],
    acknowledgeRecord?: DebeziumServerBatchAcknowledger<PubSubServerRecord>,
  ): Promise<void> {
    if (this.closed) throw new ConnectDataError('Pub/Sub server sink is closed');
    if (!this.started) throw new ConnectDataError('Pub/Sub server sink has not started');

    const deliveries: Promise<string>[] = [];
    for (const record of records) {
      const destination = destinationOf(record);
      const topicName = this.topicNameMapper(destination);
      if (typeof topicName !== 'string' || topicName.trim().length === 0) {
        throw new ConnectDataError('Pub/Sub topic name mapper returned an empty topic name');
      }
      const publisher = this.getPublisher(topicName);
      deliveries.push(publisher.publishMessage(buildMessage(record, {
        orderingEnabled: this.orderingEnabled,
        ...(this.orderingKey === undefined ? {} : { orderingKey: this.orderingKey }),
        nullKey: this.nullKey,
        headerSchemasEnabled: this.headerSchemasEnabled,
      })));
    }

    await waitForDelivery(deliveries, this.waitMessageDeliveryTimeoutMs);
    for (const record of records) acknowledgeRecord?.(record);
  }

  supportsTombstoneEvents(): boolean {
    return false;
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    this.started = false;
    this.publishers.clear();
    await withTimeout(
      this.client.close(),
      this.channelShutdownTimeoutMs,
      'Pub/Sub client shutdown timed out',
    );
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  private getPublisher(topicName: string): PubSubServerPublisher {
    let publisher = this.publishers.get(topicName);
    if (publisher !== undefined) return publisher;
    publisher = this.client.topic(topicName, this.publisherOptions());
    this.publishers.set(topicName, publisher);
    return publisher;
  }

  private publisherOptions(): PubSubServerPublishOptions {
    return {
      messageOrdering: this.orderingEnabled,
      batching: {
        maxMilliseconds: this.batchDelayThresholdMs,
        maxMessages: this.batchElementCountThreshold,
        maxBytes: this.batchRequestByteThreshold,
      },
      ...(this.flowControlEnabled ? {
        flowControlOptions: {
          maxOutstandingMessages: this.flowControlMaxOutstandingMessages,
          maxOutstandingBytes: this.flowControlMaxOutstandingBytes,
        },
      } : {}),
      gaxOpts: {
        retry: {
          backoffSettings: {
            initialRetryDelayMillis: this.retryInitialDelayMs,
            retryDelayMultiplier: this.retryDelayMultiplier,
            maxRetryDelayMillis: this.retryMaxDelayMs,
            initialRpcTimeoutMillis: this.retryInitialRpcTimeoutMs,
            rpcTimeoutMultiplier: this.retryRpcTimeoutMultiplier,
            maxRpcTimeoutMillis: this.retryMaxRpcTimeoutMs,
            totalTimeoutMillis: this.retryTotalTimeoutMs,
          },
        },
      },
    };
  }
}

function createPubSubClient(options: PubSubServerSinkOptions): PubSubServerClient {
  const endpoint = options.address ?? (options.region === undefined ? undefined : `${options.region}-pubsub.googleapis.com`);
  return new optionalGoogleCloudPubsub.PubSub({
    ...(options.projectId === undefined ? {} : { projectId: options.projectId }),
    ...(endpoint === undefined ? {} : { apiEndpoint: endpoint }),
    ...(options.address === undefined ? {} : { emulatorMode: true }),
  });
}

function buildMessage(
  record: PubSubServerRecord,
  options: {
    readonly orderingEnabled: boolean;
    readonly orderingKey?: string;
    readonly nullKey: string;
    readonly headerSchemasEnabled: boolean;
  },
): { readonly data: Buffer; readonly attributes?: Readonly<Record<string, string>>; readonly orderingKey?: string } {
  const value = recordValue(record);
  if (value !== null && value !== undefined && typeof value !== 'string' && !(value instanceof Uint8Array)) {
    throw new ConnectDataError('Pub/Sub sink requires a serialized string or byte-array value; select an Engine format');
  }
  const data = value === null || value === undefined
    ? Buffer.alloc(0)
    : typeof value === 'string'
      ? Buffer.from(value, 'utf8')
      : Buffer.from(value);
  const attributes = recordAttributes(record, options.headerSchemasEnabled);
  const orderingKey = options.orderingEnabled
    ? options.orderingKey ?? recordOrderingKey(record, options.nullKey)
    : undefined;
  return {
    data,
    ...(Object.keys(attributes).length === 0 ? {} : { attributes }),
    ...(orderingKey === undefined ? {} : { orderingKey }),
  };
}

function recordValue(record: PubSubServerRecord): unknown {
  const value = record instanceof EngineChangeEvent ? record.value : record.value;
  return value instanceof SourceRecord ? value.value : value;
}

function recordOrderingKey(record: PubSubServerRecord, nullKey: string): string | undefined {
  const key = record instanceof EngineChangeEvent && record.format?.value !== 'connect'
    ? record.key
    : sourceRecordOf(record).key;
  if (key === null || key === undefined) return nullKey;
  if (typeof key === 'string') return key;
  if (key instanceof Uint8Array) return Buffer.from(key).toString('utf8');
  return undefined;
}

function recordAttributes(record: PubSubServerRecord, headerSchemasEnabled: boolean): Record<string, string> {
  const headers = record instanceof EngineChangeEvent && record.format?.value !== 'connect' && headerSchemasEnabled
    ? record.headers
    : sourceRecordOf(record).headers;
  const attributes: Record<string, string> = {};
  for (const header of headers) {
    if (header.value === null || header.value === undefined) continue;
    attributes[header.key] = headerString(header.value);
  }
  return attributes;
}

function headerString(value: unknown): string {
  if (typeof value === 'string') return value;
  if (value instanceof Uint8Array) return Buffer.from(value).toString('utf8');
  return String(value);
}

function sourceRecordOf(record: PubSubServerRecord): SourceRecord {
  return record instanceof EngineChangeEvent ? record.sourceRecord : record;
}

function destinationOf(record: PubSubServerRecord): string {
  const destination = record instanceof EngineChangeEvent ? record.destination : record.topic;
  if (destination === null || destination.length === 0) {
    throw new ConnectDataError('Pub/Sub output requires each source record to have a destination');
  }
  return destination;
}

async function waitForDelivery(deliveries: readonly Promise<string>[], timeoutMs: number): Promise<void> {
  if (deliveries.length === 0) return;
  await withTimeout(Promise.all(deliveries), timeoutMs, 'Timed out waiting for Pub/Sub message delivery');
}

async function withTimeout<T>(operation: Promise<T>, timeoutMs: number, message: string): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      operation,
      new Promise<T>((_resolve, reject) => {
        timer = setTimeout(() => reject(new ConnectDataError(message)), timeoutMs);
      }),
    ]);
  } finally {
    if (timer !== undefined) clearTimeout(timer);
  }
}

function configString(value: unknown, name: string, allowEmpty = false): string | undefined {
  if (value === undefined || value === null || (!allowEmpty && value === '')) return undefined;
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

function configInteger(value: unknown, defaultValue: number, name: string, allowZero = false): number {
  const result = value === undefined || value === null || value === '' ? defaultValue : Number(value);
  return positiveInteger(result, name, allowZero);
}

function configLongInteger(value: unknown, defaultValue: number, name: string): number {
  if (value === undefined || value === null || value === '') return defaultValue;
  const maxLong = 9_223_372_036_854_775_807n;
  let parsed: bigint;
  try {
    if (typeof value === 'bigint') parsed = value;
    else if (typeof value === 'number' && Number.isSafeInteger(value)) parsed = BigInt(value);
    else if (typeof value === 'number' && Number.isInteger(value) && value > 0 && value <= Number(maxLong)) {
      return Number.MAX_SAFE_INTEGER;
    }
    else if (typeof value === 'string' && /^-?\d+$/u.test(value.trim())) parsed = BigInt(value.trim());
    else throw new Error('not an integer');
  } catch (error) {
    throw new ConnectDataError(`${name} must be an integer`, { cause: error });
  }
  if (parsed <= 0n) throw new ConnectDataError(`${name} must be a positive integer`);
  if (parsed > maxLong) throw new ConnectDataError(`${name} exceeds the signed 64-bit integer range`);
  return Number(parsed > BigInt(Number.MAX_SAFE_INTEGER) ? BigInt(Number.MAX_SAFE_INTEGER) : parsed);
}

function configNumber(value: unknown, defaultValue: number, name: string): number {
  const result = value === undefined || value === null || value === '' ? defaultValue : Number(value);
  return positiveNumber(result, name);
}

function positiveInteger(value: number, name: string, allowZero = false): number {
  if (!Number.isSafeInteger(value) || value < (allowZero ? 0 : 1)) {
    throw new ConnectDataError(`${name} must be a ${allowZero ? 'non-negative' : 'positive'} safe integer`);
  }
  return value;
}

function positiveNumber(value: number, name: string): number {
  if (!Number.isFinite(value) || value <= 0) throw new ConnectDataError(`${name} must be a positive finite number`);
  return value;
}
