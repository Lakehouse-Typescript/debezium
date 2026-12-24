import { optionalDependency } from '../core/optional-dependency.js';
import type { KinesisClient } from '@aws-sdk/client-kinesis';

import { ConnectDataError } from '../connect/data.js';
import type { ConnectorConfig } from '../connect/connector.js';
import { EngineChangeEvent, engineFormatSelectionFromConfig, type EngineFormatSelection, type EngineSerializationFormat } from '../engine/record-format.js';
import { SourceRecord } from '../connect/record.js';
import type { DebeziumServerBatchAcknowledger, DebeziumServerSink } from './debezium-server.js';

const optionalAwsSdkClientKinesis = optionalDependency<typeof import('@aws-sdk/client-kinesis')>('@aws-sdk/client-kinesis');
const optionalAwsSdkCredentialProviders = optionalDependency<typeof import('@aws-sdk/credential-providers')>('@aws-sdk/credential-providers');

export type KinesisServerRecord = SourceRecord | EngineChangeEvent;

export interface KinesisServerSinkOptions {
  readonly region: string;
  readonly endpoint?: string;
  readonly credentialsProfile?: string;
  readonly batchSize?: number;
  readonly maxRetries?: number;
  readonly nullKey?: string;
  readonly format?: EngineSerializationFormat;
  readonly streamNameMapper?: (destination: string) => string;
  readonly client?: KinesisClient;
}

interface KinesisPendingRecord {
  readonly record: KinesisServerRecord;
  readonly entry: { readonly PartitionKey: string; readonly Data: Uint8Array };
}

const MAX_BATCH_SIZE = 500;
const MAX_REQUEST_BYTES = 10 * 1024 * 1024;
const DEFAULT_BATCH_SIZE = 500;
const DEFAULT_RETRIES = 5;
const DEFAULT_RETRY_INTERVAL_MS = 1_000;

export class KinesisServerSink implements DebeziumServerSink<KinesisServerRecord> {
  private readonly client: KinesisClient;
  private readonly batchSize: number;
  private readonly maxRetries: number;
  private readonly nullKey: string;
  private readonly format: EngineSerializationFormat;
  private readonly streamNameMapper: (destination: string) => string;
  private started = false;
  private closed = false;

  static fromConfig(config: ConnectorConfig): KinesisServerSink {
    const prefix = 'debezium.sink.kinesis.';
    const region = configString(config[prefix + 'region'], prefix + 'region', true)!;
    const endpoint = configString(config[prefix + 'endpoint'], prefix + 'endpoint');
    const credentialsProfile = configString(config[prefix + 'credentials.profile'], prefix + 'credentials.profile');
    const batchSize = configInteger(config[prefix + 'batch.size'], DEFAULT_BATCH_SIZE, prefix + 'batch.size');
    const maxRetries = configInteger(config[prefix + 'default.retries'], DEFAULT_RETRIES, prefix + 'default.retries', true);
    const nullKey = configString(config[prefix + 'null.key'], prefix + 'null.key') ?? 'default';
    const format = engineFormatSelectionFromConfig(config)?.value ?? 'json';
    return new KinesisServerSink({
      region,
      ...(endpoint === undefined ? {} : { endpoint }),
      ...(credentialsProfile === undefined ? {} : { credentialsProfile }),
      batchSize,
      maxRetries,
      nullKey,
      format,
    });
  }

  constructor(options: KinesisServerSinkOptions) {
    if (options.region.trim().length === 0) throw new ConnectDataError('Kinesis region must be a non-empty string');
    this.batchSize = positiveInteger(options.batchSize ?? DEFAULT_BATCH_SIZE, 'batchSize');
    if (this.batchSize > MAX_BATCH_SIZE) throw new ConnectDataError(`Kinesis batchSize must not exceed ${MAX_BATCH_SIZE}`);
    this.maxRetries = nonNegativeInteger(options.maxRetries ?? DEFAULT_RETRIES, 'maxRetries');
    this.nullKey = options.nullKey ?? 'default';
    this.format = options.format ?? 'json';
    this.streamNameMapper = options.streamNameMapper ?? ((destination) => destination);
    this.client = options.client ?? new optionalAwsSdkClientKinesis.KinesisClient({
      region: options.region,
      ...(options.endpoint === undefined ? {} : { endpoint: options.endpoint }),
      ...(options.credentialsProfile === undefined ? {} : { credentials: optionalAwsSdkCredentialProviders.fromIni({ profile: options.credentialsProfile }) }),
    });
  }

  engineFormatSelection(): EngineFormatSelection {
    if (this.format === 'connect') return { value: 'connect' };
    return { key: 'json', value: this.format, header: 'json' };
  }

  start(): void {
    if (this.closed) throw new ConnectDataError('Kinesis server sink is closed');
    this.started = true;
  }

  async writeBatch(
    records: readonly KinesisServerRecord[],
    acknowledgeRecord?: DebeziumServerBatchAcknowledger<KinesisServerRecord>,
  ): Promise<void> {
    if (this.closed) throw new ConnectDataError('Kinesis server sink is closed');
    if (!this.started) throw new ConnectDataError('Kinesis server sink has not started');
    const grouped = new Map<string, KinesisServerRecord[]>();
    for (const record of records) {
      const destination = destinationOf(record);
      const group = grouped.get(destination);
      if (group === undefined) grouped.set(destination, [record]);
      else group.push(record);
    }

    for (const [destination, group] of grouped) {
      const streamName = this.streamNameMapper(destination);
      if (streamName.length === 0) throw new ConnectDataError('Kinesis stream name mapper returned an empty stream name');
      const pending = group.map((record) => ({
        record,
        entry: { PartitionKey: partitionKey(record, this.nullKey), Data: recordData(record) },
      }));
      let offset = 0;
      while (offset < pending.length) {
        let end = offset;
        let requestBytes = 0;
        while (end < pending.length && end - offset < this.batchSize) {
          const { entry } = pending[end]!;
          requestBytes += entry.Data.byteLength + Buffer.byteLength(entry.PartitionKey, 'utf8');
          if (end > offset && requestBytes > MAX_REQUEST_BYTES) break;
          end++;
        }
        const batch = pending.slice(offset, end);
        await this.sendBatch(streamName, batch);
        for (const { record } of batch) acknowledgeRecord?.(record);
        offset = end;
      }
    }
  }

  supportsTombstoneEvents(): boolean {
    return true;
  }

  close(): void {
    this.closed = true;
    this.started = false;
    this.client.destroy();
  }

  private async sendBatch(streamName: string, batch: readonly KinesisPendingRecord[]): Promise<void> {
    let pending = [...batch];
    let attempts = 0;
    while (pending.length > 0) {
      if (attempts >= this.maxRetries) {
        throw new ConnectDataError(`Exceeded ${this.maxRetries} Kinesis publish attempts for stream '${streamName}'`);
      }
      try {
        const response = await this.client.send(new optionalAwsSdkClientKinesis.PutRecordsCommand({
          StreamName: streamName,
          Records: pending.map(({ entry }) => entry),
        }));
        attempts++;
        const results = response.Records ?? [];
        const failed = pending.filter((_, index) => results[index]?.ErrorCode !== undefined);
        if (failed.length === 0 && (response.FailedRecordCount ?? 0) === 0) {
          pending = [];
          break;
        }
        if (failed.length === 0) {
          throw new ConnectDataError(`Kinesis returned ${response.FailedRecordCount} failed records without per-record errors`);
        }
        pending = failed;
        if (attempts < this.maxRetries) await delay(DEFAULT_RETRY_INTERVAL_MS);
      } catch (error) {
        if (error instanceof ConnectDataError && error.message.includes('without per-record errors')) throw error;
        attempts++;
        if (attempts >= this.maxRetries) {
          throw new ConnectDataError(`Exceeded ${this.maxRetries} Kinesis publish attempts for stream '${streamName}'`, { cause: error });
        }
        await delay(DEFAULT_RETRY_INTERVAL_MS);
      }
    }
  }
}

function destinationOf(record: KinesisServerRecord): string {
  const destination = record instanceof EngineChangeEvent
    ? record.destination
    : record.topic;
  if (destination === null || destination.length === 0) {
    throw new ConnectDataError('Kinesis output requires each source record to have a destination');
  }
  return destination;
}

function recordKey(record: KinesisServerRecord): unknown {
  return record instanceof EngineChangeEvent ? record.key : record.key;
}

function recordData(record: KinesisServerRecord): Uint8Array {
  const value = record instanceof EngineChangeEvent ? record.value : record.value;
  if (value === null || value === undefined) return Buffer.from('', 'utf8');
  if (typeof value === 'string') return Buffer.from(value, 'utf8');
  if (value instanceof Uint8Array) return Buffer.from(value);
  throw new ConnectDataError('Kinesis sink requires a serialized string or byte-array value; select an Engine format');
}

function partitionKey(record: KinesisServerRecord, nullKey: string): string {
  const key = recordKey(record);
  if (key === null || key === undefined) return nullKey;
  if (typeof key === 'string') return key;
  if (key instanceof Uint8Array) return Buffer.from(key).toString('utf8');
  throw new ConnectDataError('Kinesis partition key must be a serialized string or byte array; select an Engine format');
}

function configString(value: unknown, name: string, required = false): string | undefined {
  if (value === undefined || value === null || value === '') {
    if (required) throw new ConnectDataError(`${name} is required`);
    return undefined;
  }
  if (typeof value !== 'string') throw new ConnectDataError(`${name} must be a string`);
  return value;
}

function configInteger(value: unknown, defaultValue: number, name: string, allowZero = false): number {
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

function delay(milliseconds: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}
