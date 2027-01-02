/// <reference lib="esnext.disposable" preserve="true" />
import { createHash } from 'node:crypto';
import { optionalDependency } from '../core/optional-dependency.js';
import type { ConnectorConfig } from '../connect/connector.js';
import { ConnectDataError } from '../connect/data.js';
import { EngineChangeEvent, engineFormatSelectionFromConfig, type EngineFormatSelection, type EngineSerializationFormat } from '../engine/record-format.js';
import type { SourceRecord } from '../connect/record.js';
import type { DebeziumServerBatchAcknowledger, DebeziumServerSink } from './debezium-server.js';

const optionalAzureEventHubs = optionalDependency<typeof import('@azure/event-hubs')>('@azure/event-hubs');

export type EventHubsServerRecord = SourceRecord | EngineChangeEvent;
export type EventHubsDynamicPartitionRouting = 'DEFAULT' | 'KEY' | 'PARTITIONID' | 'KEYPARTITION';
export type EventHubsHashFunction = 'java' | 'md5' | 'sha1' | 'sha256';

export interface EventHubsBatchOptions {
  readonly partitionId?: string;
  readonly partitionKey?: string;
  readonly maxSizeInBytes?: number;
}

export interface EventHubsMessage {
  readonly body: string | Buffer;
  readonly properties: Record<string, string>;
}

/** A batch belongs to the producer that created it. */
export interface EventHubsBatch {
  readonly count: number;
  tryAdd(message: EventHubsMessage): boolean;
}

export interface EventHubsServerProducer {
  getPartitionIds(): Promise<readonly string[]>;
  createBatch(options?: EventHubsBatchOptions): Promise<EventHubsBatch>;
  sendBatch(batch: EventHubsBatch): Promise<void>;
  close(): Promise<void>;
}

export interface EventHubsServerSinkOptions {
  readonly connectionString: string;
  readonly eventHubName: string;
  readonly partitionId?: string;
  readonly partitionKey?: string;
  readonly dynamicPartitionRouting?: string;
  readonly maxBatchSize?: number;
  readonly hashMessageKeyFunction?: string;
  readonly format?: EngineSerializationFormat;
  readonly producer?: EventHubsServerProducer;
}

const DEFAULT_BATCH_SIZE = 0;
const MAX_PARTITION_KEY_LENGTH = 128;

/** Publishes serialized Debezium Server events to Azure Event Hubs. */
export class EventHubsServerSink implements DebeziumServerSink<EventHubsServerRecord> {
  private readonly connectionString: string;
  private readonly eventHubName: string;
  private readonly configuredPartitionId: string;
  private readonly configuredPartitionKey: string;
  private readonly dynamicPartitionRouting: EventHubsDynamicPartitionRouting;
  private readonly maxBatchSize: number;
  private readonly hashMessageKeyFunction: EventHubsHashFunction | undefined;
  private readonly format: EngineSerializationFormat;
  private readonly injectedProducer: EventHubsServerProducer | undefined;
  private producer: EventHubsServerProducer | undefined;
  private partitionIds: readonly string[] = [];
  private started = false;
  private closed = false;

  static fromConfig(config: ConnectorConfig): EventHubsServerSink {
    const prefix = 'debezium.sink.eventhubs.';
    const get = (name: string): unknown => configValue(config, prefix + name);
    const connectionString = optionalStringValue(get('connectionstring'), prefix + 'connectionstring');
    const eventHubName = optionalStringValue(get('hubname'), prefix + 'hubname');
    if (connectionString === undefined) throw new ConnectDataError(`${prefix}connectionstring is required`);
    if (eventHubName === undefined) throw new ConnectDataError(`${prefix}hubname is required`);
    return new EventHubsServerSink({
      connectionString,
      eventHubName,
      partitionId: optionalStringValue(get('partitionid'), prefix + 'partitionid') ?? '',
      partitionKey: optionalStringValue(get('partitionkey'), prefix + 'partitionkey') ?? '',
      dynamicPartitionRouting: optionalStringValue(get('dynamicpartitionrouting'), prefix + 'dynamicpartitionrouting') ?? 'DEFAULT',
      maxBatchSize: integerValue(get('maxbatchsize'), DEFAULT_BATCH_SIZE, prefix + 'maxbatchsize', true),
      ...(optionalStringValue(get('hashmessagekeyfunction'), prefix + 'hashmessagekeyfunction') === undefined ? {} : {
        hashMessageKeyFunction: optionalStringValue(get('hashmessagekeyfunction'), prefix + 'hashmessagekeyfunction')!,
      }),
      format: engineFormatSelectionFromConfig(config)?.value ?? 'json',
    });
  }

  constructor(options: EventHubsServerSinkOptions) {
    if (options.connectionString.trim().length === 0) throw new ConnectDataError('Event Hubs connection string must not be empty');
    if (options.eventHubName.trim().length === 0) throw new ConnectDataError('Event Hub name must not be empty');
    this.connectionString = options.connectionString;
    this.eventHubName = options.eventHubName;
    this.configuredPartitionId = options.partitionId ?? '';
    this.configuredPartitionKey = options.partitionKey ?? '';
    this.dynamicPartitionRouting = parseRoutingStrategy(options.dynamicPartitionRouting ?? 'DEFAULT');
    this.maxBatchSize = nonNegativeInteger(options.maxBatchSize ?? DEFAULT_BATCH_SIZE, 'maxBatchSize');
    this.hashMessageKeyFunction = parseHashFunction(options.hashMessageKeyFunction);
    if (this.configuredPartitionId !== '' && this.configuredPartitionKey !== '') {
      throw new ConnectDataError('Configure either eventhubs.partitionid or eventhubs.partitionkey, not both');
    }
    if (this.configuredPartitionKey.length > MAX_PARTITION_KEY_LENGTH) {
      throw new ConnectDataError(`Event Hubs partition key must be at most ${MAX_PARTITION_KEY_LENGTH} characters`);
    }
    this.format = options.format ?? 'json';
    this.injectedProducer = options.producer;
  }

  engineFormatSelection(): EngineFormatSelection {
    if (this.format === 'connect') return { value: 'connect' };
    return { key: 'json', value: this.format, header: 'json' };
  }

  async start(): Promise<void> {
    if (this.closed) throw new ConnectDataError('Event Hubs sink is closed');
    if (this.started) throw new ConnectDataError('Event Hubs sink has already started');
    this.producer = this.injectedProducer ?? new optionalAzureEventHubs.EventHubProducerClient(this.connectionString, this.eventHubName);
    this.partitionIds = Object.freeze([...(await this.producer.getPartitionIds())]);
    if (this.partitionIds.length === 0) throw new ConnectDataError('Event Hubs returned no partitions');
    if (this.configuredPartitionId !== '') {
      const partitionId = parsePartitionId(this.configuredPartitionId, 'partitionid');
      if (!this.partitionIds.includes(String(partitionId))) {
        throw new ConnectDataError(`Event Hubs partition ${partitionId} does not exist in ${this.eventHubName}`);
      }
    }
    this.started = true;
  }

  async writeBatch(
    records: readonly EventHubsServerRecord[],
    acknowledgeRecord?: DebeziumServerBatchAcknowledger<EventHubsServerRecord>,
  ): Promise<void> {
    if (this.closed) throw new ConnectDataError('Event Hubs sink is closed');
    if (!this.started || this.producer === undefined) throw new ConnectDataError('Event Hubs sink has not started');

    const latestPartitionIds = await this.producer.getPartitionIds();
    if (latestPartitionIds.length === 0) throw new ConnectDataError('Event Hubs returned no partitions');
    this.partitionIds = Object.freeze([...latestPartitionIds]);

    const batches = new Map<string, { readonly options: EventHubsBatchOptions; batch: EventHubsBatch }>();
    for (const record of records) {
      const body = eventBody(record);
      if (body === undefined) continue;
      const route = this.routeFor(record);
      let active = batches.get(route.key);
      if (active === undefined) {
        active = { options: route.options, batch: await this.createBatch(route.options) };
        batches.set(route.key, active);
      }
      const data = eventData(record, body);
      if (!active.batch.tryAdd(data)) {
        if (active.batch.count === 0) throw new ConnectDataError('Event data is too large to fit into an Event Hubs batch');
        await this.producer.sendBatch(active.batch);
        active.batch = await this.createBatch(active.options);
        if (!active.batch.tryAdd(data)) throw new ConnectDataError('Event data is too large to fit into an Event Hubs batch');
      }
    }

    for (const active of batches.values()) {
      if (active.batch.count > 0) await this.producer.sendBatch(active.batch);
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
    this.partitionIds = [];
    const producer = this.producer;
    this.producer = undefined;
    if (producer !== undefined) await producer.close();
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  private routeFor(record: EventHubsServerRecord): { readonly key: string; readonly options: EventHubsBatchOptions } {
    if (this.configuredPartitionId !== '') {
      const partitionId = String(parsePartitionId(this.configuredPartitionId, 'partitionid'));
      return { key: `partition:${partitionId}`, options: { ...this.batchSizeOptions(), partitionId } };
    }
    if (this.configuredPartitionKey !== '') {
      return { key: `key:${this.configuredPartitionKey}`, options: { ...this.batchSizeOptions(), partitionKey: this.configuredPartitionKey } };
    }

    const { key, partition } = recordKeyAndPartition(record);
    let routeKey: string | undefined;
    let routePartition: number | null = partition;
    const strategy = this.dynamicPartitionRouting;
    if (strategy === 'KEY' || strategy === 'DEFAULT' || strategy === 'KEYPARTITION') {
      if (key !== null && key !== undefined) {
        const partitionKey = hashPartitionKey(stringValue(key, 'Event Hubs record key'), this.hashMessageKeyFunction);
        if (partitionKey.length > MAX_PARTITION_KEY_LENGTH) {
          throw new ConnectDataError(`Event Hubs partition key must be at most ${MAX_PARTITION_KEY_LENGTH} characters`);
        }
        routeKey = `key:${partitionKey}`;
        return { key: routeKey, options: { ...this.batchSizeOptions(), partitionKey: effectivePartitionKey(partitionKey) } };
      }
      if (strategy === 'KEY') routePartition = null;
    }

    if (routePartition === null || routePartition === undefined) {
      return { key: 'automatic', options: this.batchSizeOptions() };
    }
    const partitionId = parsePartitionId(String(routePartition), 'source record partition');
    if (!this.partitionIds.includes(String(partitionId))) {
      throw new ConnectDataError(`Event Hubs partition ${partitionId} does not exist in ${this.eventHubName}`);
    }
    return { key: `partition:${partitionId}`, options: { ...this.batchSizeOptions(), partitionId: String(partitionId) } };
  }

  private batchSizeOptions(): EventHubsBatchOptions {
    return this.maxBatchSize === 0 ? {} : { maxSizeInBytes: this.maxBatchSize };
  }

  private createBatch(routeOptions: EventHubsBatchOptions): Promise<EventHubsBatch> {
    if (this.producer === undefined) throw new ConnectDataError('Event Hubs producer is unavailable');
    return this.producer.createBatch(routeOptions);
  }
}

function eventBody(record: EventHubsServerRecord): string | Buffer | undefined {
  const value = eventKeyAndValue(record).value;
  if (typeof value === 'string') return value;
  if (value instanceof Uint8Array) return Buffer.from(value);
  return undefined;
}

function eventData(record: EventHubsServerRecord, body: string | Buffer): EventHubsMessage {
  const properties: Record<string, string> = {};
  const headers = record instanceof EngineChangeEvent && record.format?.value !== 'connect'
    ? record.headers
    : eventKeyAndValue(record).source.headers;
  for (const header of headers) {
    properties[header.key] = stringValue(header.value, `Event Hubs header '${header.key}'`);
  }
  return { body, properties };
}

function eventKeyAndValue(record: EventHubsServerRecord): { readonly source: SourceRecord; readonly key: unknown; readonly value: unknown } {
  if (!(record instanceof EngineChangeEvent)) return { source: record, key: record.key, value: record.value };
  if (record.format?.value === 'connect') {
    return { source: record.sourceRecord, key: record.sourceRecord.key, value: record.sourceRecord.value };
  }
  return { source: record.sourceRecord, key: record.key, value: record.value };
}

function recordKeyAndPartition(record: EventHubsServerRecord): { readonly key: unknown; readonly partition: number | null } {
  if (record instanceof EngineChangeEvent) {
    const source = record.sourceRecord;
    const key = record.format?.value === 'connect' ? source.key : record.key;
    return { key, partition: record.partition ?? source.kafkaPartition };
  }
  return { key: record.key, partition: record.kafkaPartition };
}

function effectivePartitionKey(value: string): string {
  return value.trim().length === 0 ? 'default' : value;
}

function hashPartitionKey(value: string, hashFunction: EventHubsHashFunction | undefined): string {
  if (hashFunction === undefined) return value;
  if (hashFunction === 'java') {
    let hash = 0;
    for (let index = 0; index < value.length; index++) hash = (Math.imul(hash, 31) + value.charCodeAt(index)) | 0;
    return String(hash);
  }
  return createHash(hashFunction).update(value, 'utf8').digest('hex');
}

function parseRoutingStrategy(value: string): EventHubsDynamicPartitionRouting {
  const upper = value.toUpperCase();
  return upper === 'KEY' || upper === 'PARTITIONID' || upper === 'KEYPARTITION' ? upper : 'DEFAULT';
}

function parseHashFunction(value: string | undefined): EventHubsHashFunction | undefined {
  if (value === undefined || value.trim().length === 0) return undefined;
  const lower = value.toLowerCase() as EventHubsHashFunction;
  if (lower !== 'java' && lower !== 'md5' && lower !== 'sha1' && lower !== 'sha256') {
    throw new ConnectDataError('hashmessagekeyfunction must be java, md5, sha1, or sha256');
  }
  return lower;
}

function parsePartitionId(value: string, name: string): number {
  if (!/^\d+$/.test(value)) throw new ConnectDataError(`${name} must be a non-negative partition ID`);
  const id = Number(value);
  if (!Number.isSafeInteger(id)) throw new ConnectDataError(`${name} must be a safe partition ID`);
  return id;
}

function configValue(config: ConnectorConfig, name: string): unknown {
  const direct = config[name];
  if (direct !== undefined) return direct;
  const folded = name.toLowerCase();
  const match = Object.keys(config).find((key) => key.toLowerCase() === folded);
  return match === undefined ? undefined : config[match];
}

function stringValue(value: unknown, name: string): string {
  if (typeof value !== 'string') throw new ConnectDataError(`${name} must be a string`);
  return value;
}

function optionalStringValue(value: unknown, name: string): string | undefined {
  if (value === undefined || value === null || value === '') return undefined;
  return stringValue(value, name);
}

function integerValue(value: unknown, defaultValue: number, name: string, allowZero = false): number {
  const result = value === undefined || value === null || value === '' ? defaultValue : Number(value);
  return allowZero ? nonNegativeInteger(result, name) : positiveInteger(result, name);
}

function positiveInteger(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value <= 0) throw new ConnectDataError(`${name} must be a positive safe integer`);
  return value;
}

function nonNegativeInteger(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value < 0) throw new ConnectDataError(`${name} must be a non-negative safe integer`);
  return value;
}
