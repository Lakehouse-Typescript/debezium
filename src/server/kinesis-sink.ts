/// <reference lib="esnext.disposable" preserve="true" />
import { optionalDependency } from '../core/optional-dependency.js';
import type { KinesisClient, PutRecordsCommandOutput, PutRecordsRequestEntry } from '@aws-sdk/client-kinesis';

import { ConnectDataError } from '../connect/data.js';
import type { ConnectorConfig } from '../connect/connector.js';
import { EngineChangeEvent, engineFormatSelectionFromConfig, type EngineFormatSelection, type EngineSerializationFormat } from '../engine/record-format.js';
import type { SourceRecord } from '../connect/record.js';
import { publishAwsBatches } from './aws-publish.js';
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
  readonly retryIntervalMs?: number;
  readonly nullKey?: string;
  readonly format?: EngineSerializationFormat;
  readonly streamNameMapper?: (destination: string) => string;
  readonly client?: KinesisClient;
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
  private readonly retryIntervalMs: number;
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
    const retryIntervalMs = configInteger(config[prefix + 'retry.interval.ms'], DEFAULT_RETRY_INTERVAL_MS, prefix + 'retry.interval.ms', true);
    const nullKey = configString(config[prefix + 'null.key'], prefix + 'null.key') ?? 'default';
    const format = engineFormatSelectionFromConfig(config)?.value ?? 'json';
    return new KinesisServerSink({
      region,
      ...(endpoint === undefined ? {} : { endpoint }),
      ...(credentialsProfile === undefined ? {} : { credentialsProfile }),
      batchSize,
      maxRetries,
      retryIntervalMs,
      nullKey,
      format,
    });
  }

  constructor(options: KinesisServerSinkOptions) {
    if (options.region.trim().length === 0) throw new ConnectDataError('Kinesis region must be a non-empty string');
    this.batchSize = positiveInteger(options.batchSize ?? DEFAULT_BATCH_SIZE, 'batchSize');
    if (this.batchSize > MAX_BATCH_SIZE) throw new ConnectDataError(`Kinesis batchSize must not exceed ${MAX_BATCH_SIZE}`);
    this.maxRetries = nonNegativeInteger(options.maxRetries ?? DEFAULT_RETRIES, 'maxRetries');
    this.retryIntervalMs = nonNegativeInteger(options.retryIntervalMs ?? DEFAULT_RETRY_INTERVAL_MS, 'retryIntervalMs');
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
    const streams = new Map<string, string>();
    for (const record of records) {
      const destination = destinationOf(record);
      let stream = streams.get(destination);
      if (stream === undefined) {
        stream = this.streamNameMapper(destination);
        if (stream.length === 0) {
          throw new ConnectDataError('Kinesis stream name mapper returned an empty stream name');
        }
        streams.set(destination, stream);
      }
      const group = grouped.get(stream);
      if (group === undefined) {
        grouped.set(stream, [record]);
      } else {
        group.push(record);
      }
    }

    for (const [streamName, group] of grouped) {
      await publishAwsBatches(group, {
        destination: `Kinesis stream '${streamName}'`,
        maxEntries: this.batchSize,
        maxBytes: MAX_REQUEST_BYTES,
        maxRetries: this.maxRetries,
        retryIntervalMs: this.retryIntervalMs,
        prepare: (record) => {
          const key = partitionKey(record, this.nullKey);
          const data = recordData(record);
          return {
            entry: { PartitionKey: key, Data: data },
            bytes: data.byteLength + Buffer.byteLength(key, 'utf8'),
            orderingKey: key,
          };
        },
        send: (entries) => this.client.send(new optionalAwsSdkClientKinesis.PutRecordsCommand({
          StreamName: streamName,
          Records: entries,
        })),
        failedEntries: failedKinesisRecords,
      }, acknowledgeRecord);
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

  [Symbol.dispose](): void {
    this.close();
  }
}

function failedKinesisRecords(
  pending: readonly PutRecordsRequestEntry[],
  response: PutRecordsCommandOutput,
): PutRecordsRequestEntry[] {
  const results = response?.Records;
  if (!Array.isArray(results) || results.length !== pending.length) {
    throw new ConnectDataError(`Incomplete Kinesis response, expected ${pending.length} receipts`);
  }
  const failed = pending.filter((_, index) => {
    const result = results[index];
    if (result?.ErrorCode !== undefined) {
      if (typeof result.ErrorCode !== 'string' || !result.ErrorCode || result.SequenceNumber !== undefined || result.ShardId !== undefined) {
        throw new ConnectDataError(`Invalid Kinesis failure receipt at index ${index}`);
      }
      return true;
    }
    if (typeof result?.SequenceNumber !== 'string' || !result.SequenceNumber ||
        typeof result.ShardId !== 'string' || !result.ShardId || result.ErrorMessage !== undefined) {
      throw new ConnectDataError(`Invalid Kinesis success receipt at index ${index}`);
    }
    return false;
  });
  if (response.FailedRecordCount !== undefined && response.FailedRecordCount !== failed.length) {
    throw new ConnectDataError('Kinesis response failure count does not match the record receipts');
  }
  return failed;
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

function recordData(record: KinesisServerRecord): Uint8Array {
  const value = record.value;
  if (value === null || value === undefined) return Buffer.from('', 'utf8');
  if (typeof value === 'string') return Buffer.from(value, 'utf8');
  if (value instanceof Uint8Array) return Buffer.from(value);
  throw new ConnectDataError('Kinesis sink requires a serialized string or byte-array value; select an Engine format');
}

function partitionKey(record: KinesisServerRecord, nullKey: string): string {
  const key = record.key;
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
