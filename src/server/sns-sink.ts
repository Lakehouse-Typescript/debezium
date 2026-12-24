import { optionalDependency } from '../core/optional-dependency.js';
import type { PublishBatchCommand, PublishBatchCommandOutput, PublishBatchRequestEntry } from '@aws-sdk/client-sns';

import type { ConnectorConfig } from '../connect/connector.js';
import { ConnectDataError } from '../connect/data.js';
import { SourceRecord } from '../connect/record.js';
import { EngineChangeEvent, engineFormatSelectionFromConfig, type EngineFormatSelection, type EngineSerializationFormat } from '../engine/record-format.js';
import type { DebeziumServerBatchAcknowledger, DebeziumServerSink } from './debezium-server.js';

const optionalAwsSdkClientSns = optionalDependency<typeof import('@aws-sdk/client-sns')>('@aws-sdk/client-sns');
const optionalAwsSdkCredentialProviders = optionalDependency<typeof import('@aws-sdk/credential-providers')>('@aws-sdk/credential-providers');

export type SnsServerRecord = SourceRecord | EngineChangeEvent;

export interface SnsServerClient {
  send(command: PublishBatchCommand): Promise<PublishBatchCommandOutput>;
  destroy(): void;
}

export interface SnsServerSinkOptions {
  readonly region: string;
  readonly topicArn?: string;
  readonly topicArnPrefix?: string;
  readonly credentialsProfile?: string;
  readonly endpoint?: string;
  readonly maxRetries?: number;
  readonly messageGroupIdHeader?: string;
  readonly messageDeduplicationIdHeader?: string;
  readonly defaultMessageGroupId?: string;
  readonly messageGroupIdEnabled?: boolean;
  readonly format?: EngineSerializationFormat;
  readonly topicNameMapper?: (destination: string) => string;
  readonly client?: SnsServerClient;
}

interface SnsPendingMessage {
  readonly record: SnsServerRecord;
  readonly entry: PublishBatchRequestEntry;
}

const DEFAULT_MAX_RETRIES = 5;
const DEFAULT_RETRY_INTERVAL_MS = 1_000;
const DEFAULT_MESSAGE_GROUP_ID_HEADER = 'aggregateId';
const DEFAULT_MESSAGE_GROUP_ID = 'default';
const MAX_BATCH_SIZE = 10;
const MAX_MESSAGE_SIZE_BYTES = 256 * 1024;
const MAX_BATCH_SIZE_BYTES = 256 * 1024;

export class SnsServerSink implements DebeziumServerSink<SnsServerRecord> {
  private readonly client: SnsServerClient;
  private readonly topicArn: string | undefined;
  private readonly topicArnPrefix: string | undefined;
  private readonly maxRetries: number;
  private readonly messageGroupIdHeader: string;
  private readonly messageDeduplicationIdHeader: string | undefined;
  private readonly defaultMessageGroupId: string;
  private readonly messageGroupIdEnabled: boolean;
  private readonly format: EngineSerializationFormat;
  private readonly topicNameMapper: (destination: string) => string;
  private started = false;
  private closed = false;

  static fromConfig(config: ConnectorConfig): SnsServerSink {
    const prefix = 'debezium.sink.sns.';
    const region = configString(config[prefix + 'region'], prefix + 'region', true)!;
    const topicArn = configString(config[prefix + 'topic.arn'], prefix + 'topic.arn');
    const topicArnPrefix = configString(config[prefix + 'topic.arn.prefix'], prefix + 'topic.arn.prefix');
    const credentialsProfile = configString(config[prefix + 'credentials.profile'], prefix + 'credentials.profile');
    const endpoint = configString(config[prefix + 'endpoint'], prefix + 'endpoint');
    const maxRetries = configInteger(config[prefix + 'default.retries'], DEFAULT_MAX_RETRIES, prefix + 'default.retries');
    const messageGroupIdHeader = configString(
      config[prefix + 'message.group.id.header'] ?? config[prefix + 'fifo.message.group.id.header'],
      prefix + 'message.group.id.header',
    ) ?? DEFAULT_MESSAGE_GROUP_ID_HEADER;
    const messageDeduplicationIdHeader = configString(config[prefix + 'fifo.message.dedup.id.header'], prefix + 'fifo.message.dedup.id.header');
    const defaultMessageGroupId = configString(
      config[prefix + 'message.group.id.default'] ?? config[prefix + 'fifo.default.group.id'],
      prefix + 'message.group.id.default',
    ) ?? DEFAULT_MESSAGE_GROUP_ID;
    const messageGroupIdEnabled = configBoolean(config[prefix + 'message.group.id.enabled'], false, prefix + 'message.group.id.enabled');
    const format = engineFormatSelectionFromConfig(config)?.value ?? 'json';
    return new SnsServerSink({
      region,
      ...(topicArn === undefined ? {} : { topicArn }),
      ...(topicArnPrefix === undefined ? {} : { topicArnPrefix }),
      ...(credentialsProfile === undefined ? {} : { credentialsProfile }),
      ...(endpoint === undefined ? {} : { endpoint }),
      maxRetries,
      messageGroupIdHeader,
      ...(messageDeduplicationIdHeader === undefined ? {} : { messageDeduplicationIdHeader }),
      defaultMessageGroupId,
      messageGroupIdEnabled,
      format,
    });
  }

  constructor(options: SnsServerSinkOptions) {
    if (options.region.trim().length === 0) throw new ConnectDataError('SNS region must be a non-empty string');
    this.topicArn = options.topicArn;
    this.topicArnPrefix = options.topicArnPrefix;
    this.maxRetries = nonNegativeInteger(options.maxRetries ?? DEFAULT_MAX_RETRIES, 'maxRetries');
    this.messageGroupIdHeader = options.messageGroupIdHeader ?? DEFAULT_MESSAGE_GROUP_ID_HEADER;
    this.messageDeduplicationIdHeader = options.messageDeduplicationIdHeader;
    this.defaultMessageGroupId = options.defaultMessageGroupId ?? DEFAULT_MESSAGE_GROUP_ID;
    this.messageGroupIdEnabled = options.messageGroupIdEnabled ?? false;
    this.format = options.format ?? 'json';
    this.topicNameMapper = options.topicNameMapper ?? ((destination) => destination);
    this.client = options.client ?? new optionalAwsSdkClientSns.SNSClient({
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
    if (this.closed) throw new ConnectDataError('SNS server sink is closed');
    this.started = true;
  }

  async writeBatch(
    records: readonly SnsServerRecord[],
    acknowledgeRecord?: DebeziumServerBatchAcknowledger<SnsServerRecord>,
  ): Promise<void> {
    if (this.closed) throw new ConnectDataError('SNS server sink is closed');
    if (!this.started) throw new ConnectDataError('SNS server sink has not started');

    const grouped = new Map<string, SnsServerRecord[]>();
    for (const record of records) {
      const destination = destinationOf(record);
      const topicArn = this.resolveTopicArn(destination);
      // SNS rejects empty messages.
      if (messageBody(record, sourceRecordOf(record)).length === 0) {
        acknowledgeRecord?.(record);
        continue;
      }
      const group = grouped.get(topicArn);
      if (group === undefined) grouped.set(topicArn, [record]);
      else group.push(record);
    }

    for (const [topicArn, destinationRecords] of grouped) {
      const isFifo = topicArn.endsWith('.fifo');
      let offset = 0;
      while (offset < destinationRecords.length) {
        const batch: SnsPendingMessage[] = [];
        let batchSizeBytes = 0;
        while (offset < destinationRecords.length && batch.length < MAX_BATCH_SIZE) {
          const record = destinationRecords[offset]!;
          const entry = this.buildEntry(record, String(batch.length), isFifo);
          const messageSize = entrySize(entry);
          if (batch.length > 0 && batchSizeBytes + messageSize > MAX_BATCH_SIZE_BYTES) break;
          batch.push({ record, entry });
          batchSizeBytes += messageSize;
          offset++;
        }
        await this.sendBatchWithRetry(batch, topicArn);
        for (const { record } of batch) acknowledgeRecord?.(record);
      }
    }
  }

  supportsTombstoneEvents(): boolean {
    return true;
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    this.started = false;
    this.client.destroy();
  }

  private resolveTopicArn(destination: string): string {
    const mapped = this.topicNameMapper(destination);
    if (mapped.startsWith('arn:')) return mapped;
    if (this.topicArnPrefix !== undefined) return this.topicArnPrefix + mapped;
    return this.topicArn ?? mapped;
  }

  private buildEntry(record: SnsServerRecord, id: string, isFifo: boolean): PublishBatchRequestEntry {
    const sourceRecord = sourceRecordOf(record);
    const message = messageBody(record, sourceRecord);
    const messageSize = Buffer.byteLength(message, 'utf8');
    if (messageSize > MAX_MESSAGE_SIZE_BYTES) {
      throw new ConnectDataError(`SNS message size (${messageSize} bytes) exceeds the 256 KiB limit for destination ${destinationOf(record)}`);
    }

    const headers = rawHeaders(record);
    const messageAttributes = Object.fromEntries([...headers].map(([key, value]) => [key, { DataType: 'String', StringValue: value }]));
    const key = sourceRecord.key;
    const messageGroupId = headers.get(this.messageGroupIdHeader) ?? (key === null ? this.defaultMessageGroupId : asString(key));
    const deduplicationId = this.messageDeduplicationIdHeader === undefined
      ? undefined
      : headers.get(this.messageDeduplicationIdHeader);

    return {
      Id: id,
      Message: message,
      ...(Object.keys(messageAttributes).length === 0 ? {} : { MessageAttributes: messageAttributes }),
      ...(isFifo || this.messageGroupIdEnabled ? { MessageGroupId: messageGroupId } : {}),
      ...(isFifo && deduplicationId !== undefined ? { MessageDeduplicationId: deduplicationId } : {}),
    };
  }

  private async sendBatchWithRetry(batch: readonly SnsPendingMessage[], topicArn: string): Promise<void> {
    let attempts = 0;
    let pending = [...batch];
    while (pending.length > 0) {
      if (attempts >= this.maxRetries) {
        throw new ConnectDataError(`Exceeded maximum of ${this.maxRetries} attempts to publish SNS batch to ${topicArn}`);
      }
      try {
        const response = await this.client.send(new optionalAwsSdkClientSns.PublishBatchCommand({
          TopicArn: topicArn,
          PublishBatchRequestEntries: pending.map(({ entry }) => entry),
        }));
        const failedIds = new Set((response.Failed ?? []).flatMap((failure) => failure.Id === undefined ? [] : [failure.Id]));
        if (failedIds.size === 0) {
          pending = [];
          continue;
        }
        pending = pending.filter(({ entry }) => entry.Id !== undefined && failedIds.has(entry.Id));
        attempts++;
        if (pending.length > 0 && attempts < this.maxRetries) await delay(DEFAULT_RETRY_INTERVAL_MS);
      } catch (error) {
        attempts++;
        if (attempts >= this.maxRetries) {
          throw new ConnectDataError(`Exceeded maximum of ${this.maxRetries} attempts to publish SNS batch to ${topicArn}`, { cause: error });
        }
        await delay(DEFAULT_RETRY_INTERVAL_MS);
      }
    }
  }
}

function sourceRecordOf(record: SnsServerRecord): SourceRecord {
  return record instanceof EngineChangeEvent ? record.sourceRecord : record;
}

function destinationOf(record: SnsServerRecord): string {
  const destination = record instanceof EngineChangeEvent ? record.destination : record.topic;
  if (destination === null || destination.length === 0) throw new ConnectDataError('SNS output requires each source record to have a destination');
  return destination;
}

function messageBody(record: SnsServerRecord, sourceRecord: SourceRecord): string {
  const rawValue = sourceRecord.value;
  if (rawValue === null) return '';
  if (typeof rawValue === 'string') return rawValue;
  const formattedValue = record instanceof EngineChangeEvent ? record.value : rawValue;
  const value = formattedValue instanceof SourceRecord ? formattedValue.value : formattedValue;
  return asString(value);
}

function entrySize(entry: PublishBatchRequestEntry): number {
  let size = Buffer.byteLength(entry.Message ?? '', 'utf8');
  for (const [name, { DataType = '', StringValue = '' }] of Object.entries(entry.MessageAttributes ?? {})) {
    size += Buffer.byteLength(name, 'utf8') + Buffer.byteLength(DataType, 'utf8') + Buffer.byteLength(StringValue, 'utf8');
  }
  return size;
}

function rawHeaders(record: SnsServerRecord): Map<string, string> {
  const headers = new Map<string, string>();
  for (const header of sourceRecordOf(record).headers) {
    if (header.value !== null && header.value !== undefined) headers.set(header.key, asString(header.value));
  }
  return headers;
}

function asString(value: unknown): string {
  if (typeof value === 'string') return value;
  if (value instanceof Uint8Array) return Buffer.from(value).toString('utf8');
  if (value === null) return 'null';
  if (typeof value === 'object') {
    try {
      return JSON.stringify(value) ?? '';
    } catch (error) {
      throw new ConnectDataError('SNS value could not be serialized as text', { cause: error });
    }
  }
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

function configInteger(value: unknown, defaultValue: number, name: string): number {
  const result = value === undefined || value === null || value === '' ? defaultValue : Number(value);
  return nonNegativeInteger(result, name);
}

function configBoolean(value: unknown, defaultValue: boolean, name: string): boolean {
  if (value === undefined || value === null || value === '') return defaultValue;
  if (typeof value === 'boolean') return value;
  if (typeof value === 'string' && value.toLowerCase() === 'true') return true;
  if (typeof value === 'string' && value.toLowerCase() === 'false') return false;
  throw new ConnectDataError(`${name} must be a boolean`);
}

function nonNegativeInteger(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value < 0) throw new ConnectDataError(`${name} must be a non-negative safe integer`);
  return value;
}

function delay(milliseconds: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}
