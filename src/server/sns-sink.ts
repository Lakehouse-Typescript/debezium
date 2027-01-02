/// <reference lib="esnext.disposable" preserve="true" />
import { optionalDependency } from '../core/optional-dependency.js';
import type { PublishBatchCommand, PublishBatchCommandOutput, PublishBatchRequestEntry } from '@aws-sdk/client-sns';

import type { ConnectorConfig } from '../connect/connector.js';
import { stringifyConnectJson } from '../connect/converter.js';
import { ConnectDataError } from '../connect/data.js';
import { SourceRecord } from '../connect/record.js';
import { EngineChangeEvent, engineFormatSelectionFromConfig, type EngineFormatSelection, type EngineSerializationFormat } from '../engine/record-format.js';
import { publishAwsBatches } from './aws-publish.js';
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
  readonly retryIntervalMs?: number;
  readonly messageGroupIdHeader?: string;
  readonly messageDeduplicationIdHeader?: string;
  readonly defaultMessageGroupId?: string;
  readonly messageGroupIdEnabled?: boolean;
  readonly format?: EngineSerializationFormat;
  readonly topicNameMapper?: (destination: string) => string;
  readonly client?: SnsServerClient;
}

const DEFAULT_MAX_RETRIES = 5;
const DEFAULT_RETRY_INTERVAL_MS = 1_000;
const DEFAULT_MESSAGE_GROUP_ID_HEADER = 'aggregateId';
const DEFAULT_MESSAGE_GROUP_ID = 'default';
const MAX_BATCH_SIZE = 10;
const MAX_BATCH_SIZE_BYTES = 256 * 1024;

export class SnsServerSink implements DebeziumServerSink<SnsServerRecord> {
  private readonly client: SnsServerClient;
  private readonly topicArn: string | undefined;
  private readonly topicArnPrefix: string | undefined;
  private readonly maxRetries: number;
  private readonly retryIntervalMs: number;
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
    const retryIntervalMs = configInteger(config[prefix + 'retry.interval.ms'], DEFAULT_RETRY_INTERVAL_MS, prefix + 'retry.interval.ms');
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
      retryIntervalMs,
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
    this.retryIntervalMs = nonNegativeInteger(options.retryIntervalMs ?? DEFAULT_RETRY_INTERVAL_MS, 'retryIntervalMs');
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
      const group = grouped.get(topicArn);
      if (group === undefined) grouped.set(topicArn, [record]);
      else group.push(record);
    }

    for (const [topicArn, destinationRecords] of grouped) {
      const isFifo = topicArn.endsWith('.fifo');
      await publishAwsBatches(destinationRecords, {
        destination: `SNS topic '${topicArn}'`,
        maxEntries: MAX_BATCH_SIZE,
        maxBytes: MAX_BATCH_SIZE_BYTES,
        maxRetries: this.maxRetries,
        retryIntervalMs: this.retryIntervalMs,
        prepare: (record, index) => {
          const message = messageBody(record, sourceRecordOf(record));
          if (message.length === 0) {
            // SNS rejects empty messages.
            return null;
          }
          const entry = this.buildEntry(record, String(index), message, isFifo);
          return { entry, bytes: entrySize(entry), orderingKey: isFifo ? entry.MessageGroupId : undefined };
        },
        send: (entries) => this.client.send(new optionalAwsSdkClientSns.PublishBatchCommand({
          TopicArn: topicArn,
          PublishBatchRequestEntries: entries,
        })),
        failedEntries: failedSnsMessages,
      }, acknowledgeRecord);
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

  [Symbol.dispose](): void {
    this.close();
  }

  private resolveTopicArn(destination: string): string {
    const mapped = this.topicNameMapper(destination);
    if (mapped.startsWith('arn:')) return mapped;
    if (this.topicArnPrefix !== undefined) return this.topicArnPrefix + mapped;
    return this.topicArn ?? mapped;
  }

  private buildEntry(record: SnsServerRecord, id: string, message: string, isFifo: boolean): PublishBatchRequestEntry {
    const headers = rawHeaders(record);
    const messageAttributes = Object.fromEntries([...headers].map(([key, value]) => [key, { DataType: 'String', StringValue: value }]));
    const key = sourceRecordOf(record).key;
    let messageGroupId: string | undefined;
    if (isFifo || this.messageGroupIdEnabled) {
      messageGroupId = headers.get(this.messageGroupIdHeader) ?? (key === null ? this.defaultMessageGroupId : asString(key));
    }
    const deduplicationId = this.messageDeduplicationIdHeader === undefined
      ? undefined
      : headers.get(this.messageDeduplicationIdHeader);

    return {
      Id: id,
      Message: message,
      ...(Object.keys(messageAttributes).length === 0 ? {} : { MessageAttributes: messageAttributes }),
      ...(messageGroupId === undefined ? {} : { MessageGroupId: messageGroupId }),
      ...(isFifo && deduplicationId !== undefined ? { MessageDeduplicationId: deduplicationId } : {}),
    };
  }
}

function failedSnsMessages(
  pending: readonly PublishBatchRequestEntry[],
  response: PublishBatchCommandOutput,
): PublishBatchRequestEntry[] {
  const { Successful = [], Failed = [] } = response ?? {};
  if (!Array.isArray(Successful) || !Array.isArray(Failed) || Successful.length + Failed.length !== pending.length) {
    throw new ConnectDataError(`Incomplete SNS response, expected ${pending.length} receipts`);
  }
  // SNS may return successes and failures in any order. Each request ID must occur exactly once.
  const expected = new Set(pending.map((entry) => entry.Id));
  const failed = new Set<string>();
  for (const item of Successful) {
    if (!expected.delete(item?.Id) || typeof item.MessageId !== 'string' || !item.MessageId) {
      throw new ConnectDataError('Invalid or duplicate SNS success receipt');
    }
  }
  for (const item of Failed) {
    if (typeof item?.Id !== 'string' || !expected.delete(item.Id) || typeof item.Code !== 'string' || !item.Code || typeof item.SenderFault !== 'boolean') {
      throw new ConnectDataError('Invalid or duplicate SNS failure receipt');
    }
    if (item.SenderFault) {
      throw new ConnectDataError(`SNS rejected entry ${item.Id} with ${item.Code}`);
    }
    failed.add(item.Id);
  }
  return pending.filter((entry) => entry.Id !== undefined && failed.has(entry.Id));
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
      return stringifyConnectJson(value);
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
