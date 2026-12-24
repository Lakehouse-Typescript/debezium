import { optionalDependency } from '../core/optional-dependency.js';
import type { SendMessageCommand } from '@aws-sdk/client-sqs';

import type { ConnectorConfig } from '../connect/connector.js';
import { ConnectDataError } from '../connect/data.js';
import { SourceRecord } from '../connect/record.js';
import { EngineChangeEvent, engineFormatSelectionFromConfig, type EngineFormatSelection, type EngineSerializationFormat } from '../engine/record-format.js';
import type { DebeziumServerBatchAcknowledger, DebeziumServerSink } from './debezium-server.js';

const optionalAwsSdkClientSqs = optionalDependency<typeof import('@aws-sdk/client-sqs')>('@aws-sdk/client-sqs');
const optionalAwsSdkCredentialProviders = optionalDependency<typeof import('@aws-sdk/credential-providers')>('@aws-sdk/credential-providers');

export type SqsServerRecord = SourceRecord | EngineChangeEvent;

export interface SqsServerClient {
  send(command: SendMessageCommand): Promise<unknown>;
  destroy(): void;
}

export interface SqsServerSinkOptions {
  readonly region: string;
  readonly queueUrl: string;
  readonly endpoint?: string;
  readonly credentialsProfile?: string;
  readonly fifoMessageGroupId?: string;
  readonly format?: EngineSerializationFormat;
  readonly maxAttempts?: number;
  readonly retryIntervalMs?: number;
  readonly client?: SqsServerClient;
}

const DEFAULT_MESSAGE_GROUP_ID = 'cdc-group';
const DEFAULT_MAX_ATTEMPTS = 5;
const DEFAULT_RETRY_INTERVAL_MS = 1_000;

export class SqsServerSink implements DebeziumServerSink<SqsServerRecord> {
  private readonly client: SqsServerClient;
  private readonly queueUrl: string;
  private readonly fifoMessageGroupId: string;
  private readonly maxAttempts: number;
  private readonly retryIntervalMs: number;
  private readonly format: EngineSerializationFormat;
  private started = false;
  private closed = false;

  static fromConfig(config: ConnectorConfig): SqsServerSink {
    const prefix = 'debezium.sink.sqs.';
    const region = configString(config[prefix + 'region'], prefix + 'region', true)!;
    const queueUrl = configString(config[prefix + 'queue.url'], prefix + 'queue.url', true)!;
    const endpoint = configString(config[prefix + 'endpoint'], prefix + 'endpoint');
    const credentialsProfile = configString(config[prefix + 'credentials.profile'], prefix + 'credentials.profile');
    const fifoMessageGroupId = configString(config[prefix + 'fifo.message.group.id'], prefix + 'fifo.message.group.id') ?? DEFAULT_MESSAGE_GROUP_ID;
    const format = engineFormatSelectionFromConfig(config)?.value ?? 'json';
    return new SqsServerSink({
      region,
      queueUrl,
      ...(endpoint === undefined ? {} : { endpoint }),
      ...(credentialsProfile === undefined ? {} : { credentialsProfile }),
      fifoMessageGroupId,
      format,
    });
  }

  constructor(options: SqsServerSinkOptions) {
    if (options.region.trim().length === 0) throw new ConnectDataError('SQS region must be a non-empty string');
    if (options.queueUrl.trim().length === 0) throw new ConnectDataError('SQS queueUrl must be a non-empty string');
    this.queueUrl = options.queueUrl;
    this.fifoMessageGroupId = options.fifoMessageGroupId ?? DEFAULT_MESSAGE_GROUP_ID;
    if (this.fifoMessageGroupId.length === 0) throw new ConnectDataError('SQS FIFO message group ID must be a non-empty string');
    this.maxAttempts = positiveInteger(options.maxAttempts ?? DEFAULT_MAX_ATTEMPTS, 'maxAttempts');
    this.retryIntervalMs = nonNegativeInteger(options.retryIntervalMs ?? DEFAULT_RETRY_INTERVAL_MS, 'retryIntervalMs');
    this.format = options.format ?? 'json';
    this.client = options.client ?? new optionalAwsSdkClientSqs.SQSClient({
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
    if (this.closed) throw new ConnectDataError('SQS server sink is closed');
    this.started = true;
  }

  async writeBatch(
    records: readonly SqsServerRecord[],
    acknowledgeRecord?: DebeziumServerBatchAcknowledger<SqsServerRecord>,
  ): Promise<void> {
    if (this.closed) throw new ConnectDataError('SQS server sink is closed');
    if (!this.started) throw new ConnectDataError('SQS server sink has not started');
    for (const record of records) {
      // SQS rejects empty messages.
      const body = messageBody(record);
      if (body.length > 0) await this.sendWithRetries(body);
      acknowledgeRecord?.(record);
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

  private async sendWithRetries(body: string): Promise<void> {
    let lastFailure: unknown;
    for (let attempt = 1; attempt <= this.maxAttempts; attempt++) {
      try {
        await this.client.send(new optionalAwsSdkClientSqs.SendMessageCommand({
          QueueUrl: this.queueUrl,
          MessageBody: body,
          ...(this.queueUrl.endsWith('.fifo') ? { MessageGroupId: this.fifoMessageGroupId } : {}),
        }));
        return;
      } catch (error) {
        if (isRejectedRequest(error)) throw error;
        lastFailure = error;
        if (attempt < this.maxAttempts) await delay(this.retryIntervalMs);
      }
    }
    throw new ConnectDataError(`Exceeded maximum of ${this.maxAttempts} attempts to publish SQS event`, {
      ...(lastFailure === undefined ? {} : { cause: lastFailure }),
    });
  }
}

function messageBody(record: SqsServerRecord): string {
  const formattedValue = record.value;
  const value = formattedValue instanceof SourceRecord ? formattedValue.value : formattedValue;
  if (value === null || value === undefined) return '';
  if (typeof value === 'string') return value;
  if (value instanceof Uint8Array) return Buffer.from(value).toString('utf8');
  if (typeof value === 'object') {
    try {
      return JSON.stringify(value) ?? '';
    } catch (error) {
      throw new ConnectDataError('SQS message value could not be serialized as text', { cause: error });
    }
  }
  return String(value);
}

/** The AWS SDK adds `$metadata` to every error, including connection failures. */
function isRejectedRequest(error: unknown): boolean {
  if (typeof error !== 'object' || error === null) return false;
  const { name = '', $metadata, $retryable } = error as {
    name?: string; $metadata?: { httpStatusCode?: number }; $retryable?: object;
  };
  const status = $metadata?.httpStatusCode ?? 0;
  return status >= 400 && status < 500 && status !== 408 && status !== 429 &&
    $retryable === undefined && !/throttl|overlimit/i.test(name);
}

function configString(value: unknown, name: string, required = false): string | undefined {
  if (value === undefined || value === null || value === '') {
    if (required) throw new ConnectDataError(`${name} is required`);
    return undefined;
  }
  if (typeof value !== 'string') throw new ConnectDataError(`${name} must be a string`);
  return value;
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
