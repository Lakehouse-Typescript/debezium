/// <reference lib="esnext.disposable" preserve="true" />
import {
  Kafka,
  type Consumer,
  type ConsumerConfig,
  type EachBatchPayload,
  type KafkaConfig,
  type KafkaMessage,
} from 'kafkajs';
import { ConnectDataError, Schema } from './data.js';
import {
  toConnectDataAsync,
  toConnectHeaderAsync,
  type Converter,
  type HeaderConverter,
} from './converter.js';
import {
  createConnectConverterSet,
  ConverterRegistry,
} from './converter-registry.js';
import type { ConnectConversionStage } from './error-handling.js';
import type { RecordHeader } from './record.js';
import type {
  SinkRecordSource,
  SinkRecordSourceHandlers,
  SinkSubscription,
} from './sink-worker.js';
import { SinkRecord, type SinkTimestampType } from './sink-record.js';
import type { SinkPartitionOffset, TopicPartition } from './sink-connector.js';

export interface KafkaJsSinkRecordSourceOptions {
  readonly kafka: KafkaConfig;
  readonly consumer: ConsumerConfig;
  /** Where a group without committed offsets starts. Defaults to true, like Kafka Connect. */
  readonly fromBeginning?: boolean;
  readonly heartbeatIntervalMs?: number;
  readonly converterConfig?: Readonly<Record<string, unknown>>;
  readonly converterRegistry?: ConverterRegistry;
  readonly keyConverter?: Converter;
  readonly keyConverterConfig?: Readonly<Record<string, unknown>>;
  readonly valueConverter?: Converter;
  readonly valueConverterConfig?: Readonly<Record<string, unknown>>;
  readonly headerConverter?: HeaderConverter;
  readonly headerConverterConfig?: Readonly<Record<string, unknown>>;
}

/** KafkaJS adapter that decodes Kafka messages into sink records and commits worker-approved offsets. */
export class KafkaJsSinkRecordSource implements SinkRecordSource {
  private readonly consumer: Consumer;
  private readonly keyConverter: Converter;
  private readonly valueConverter: Converter;
  private readonly headerConverter: HeaderConverter;
  private readonly fromBeginning: boolean;
  private readonly heartbeatIntervalMs: number;
  private readonly assignment = new Map<string, TopicPartition>();
  private readonly eventRemovers: Array<() => void> = [];
  private readonly stoppedSignal: Promise<void>;
  private resolveStopped!: () => void;
  private lifecycle = Promise.resolve();
  private runOperation: Promise<void> | null = null;
  private stopOperation: Promise<void> | null = null;
  private closeOperation: Promise<void> | null = null;
  private runError: unknown;
  private readonly groupErrors = new WeakSet<object>();
  private revocation: 'none' | 'revoked' | 'lost' = 'none';
  private hasRunError = false;
  private connectionAttempted = false;
  private connected = false;
  private runRequested = false;
  private stopped = false;
  private closed = false;

  constructor(options: KafkaJsSinkRecordSourceOptions) {
    this.consumer = new Kafka(options.kafka).consumer(options.consumer);
    const converters = createConnectConverterSet({
      ...(options.converterConfig === undefined ? {} : { config: options.converterConfig }),
      ...(options.converterRegistry === undefined ? {} : { registry: options.converterRegistry }),
      ...(options.keyConverter === undefined ? {} : { keyConverter: options.keyConverter }),
      ...(options.valueConverter === undefined ? {} : { valueConverter: options.valueConverter }),
      ...(options.headerConverter === undefined ? {} : { headerConverter: options.headerConverter }),
      ...(options.keyConverterConfig === undefined ? {} : { keyConverterConfig: options.keyConverterConfig }),
      ...(options.valueConverterConfig === undefined ? {} : { valueConverterConfig: options.valueConverterConfig }),
      ...(options.headerConverterConfig === undefined ? {} : { headerConverterConfig: options.headerConverterConfig }),
    });
    this.keyConverter = converters.key;
    this.valueConverter = converters.value;
    this.headerConverter = converters.header;
    this.fromBeginning = options.fromBeginning ?? true;
    this.heartbeatIntervalMs = options.heartbeatIntervalMs ?? 3000;
    validateHeartbeatInterval(this.heartbeatIntervalMs);
    this.stoppedSignal = new Promise((resolve) => {
      this.resolveStopped = resolve;
    });
  }

  run(subscription: SinkSubscription, handlers: SinkRecordSourceHandlers, signal: AbortSignal): Promise<void> {
    if (this.stopped || this.closed) return Promise.reject(new ConnectDataError('Kafka sink record source is stopped'));
    if (this.runOperation !== null) return Promise.reject(new ConnectDataError('Kafka sink record source can only run once'));
    this.runRequested = true;
    this.runOperation = this.runOnce(subscription, handlers, signal);
    return this.runOperation;
  }

  async commitOffsets(offsets: readonly SinkPartitionOffset[]): Promise<void> {
    if (!this.connected || this.closed) throw new ConnectDataError('Kafka sink record source is not connected');
    // Another member may already own and have advanced lost partitions.
    if (offsets.length === 0 || this.revocation === 'lost') return;
    try {
      await this.consumer.commitOffsets(offsets.map(({ partition, offset }) => ({
        topic: partition.topic,
        partition: partition.partition,
        offset: offset.offset.toString(),
        ...(offset.metadata === undefined ? {} : { metadata: offset.metadata }),
      })));
    } catch (error) {
      if (!isGroupError(error)) throw error;
      // The next owner reads the uncommitted records again.
      if (this.revocation === 'revoked' || this.stopped) return;
      this.groupErrors.add(error);
      throw error;
    }
  }

  pause(partitions: readonly TopicPartition[]): void {
    if (partitions.length === 0) return;
    this.consumer.pause(groupPartitions(partitions));
  }

  resume(partitions: readonly TopicPartition[]): void {
    if (partitions.length === 0) return;
    this.consumer.resume(groupPartitions(partitions));
  }

  stop(): Promise<void> {
    if (this.stopOperation !== null) return this.stopOperation;
    this.stopped = true;
    this.stopOperation = Promise.resolve().then(() => {
      if (this.assignment.size > 0) this.consumer.pause(groupPartitions([...this.assignment.values()]));
    });
    this.resolveStopped();
    return this.stopOperation;
  }

  close(): Promise<void> {
    if (this.closeOperation !== null) return this.closeOperation;
    this.closed = true;
    this.closeOperation = this.closeResources();
    return this.closeOperation;
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  private async runOnce(
    subscription: SinkSubscription,
    handlers: SinkRecordSourceHandlers,
    signal: AbortSignal,
  ): Promise<void> {
    const onAbort = () => { void this.stop().catch(() => undefined); };
    signal.addEventListener('abort', onAbort, { once: true });
    try {
      if (signal.aborted) {
        await this.stop();
        return;
      }
      this.connectionAttempted = true;
      await this.consumer.connect();
      this.connected = true;
      if (signal.aborted || this.stopped) {
        await this.stop();
        return;
      }
      await this.subscribe(subscription);
      if (signal.aborted || this.stopped) {
        await this.stop();
        return;
      }
      this.installLifecycleHandlers(handlers);
      this.eventRemovers.push(this.consumer.on(this.consumer.events.CRASH, ({ payload }) => {
        if (!payload.restart) this.fail(payload.error);
      }));

      await this.consumer.run({
        autoCommit: false,
        eachBatchAutoResolve: false,
        partitionsConsumedConcurrently: 1,
        eachBatch: async (payload) => this.handleBatch(payload, handlers, signal),
      });
      await this.stoppedSignal;
      await this.lifecycle;
      await this.stopOperation;
      if (this.hasRunError) throw this.runError;
    } catch (error) {
      this.captureError(error);
      const stopError = await this.stop().then(() => undefined, (failure: unknown) => failure);
      if (stopError !== undefined) throw new AggregateError([error, stopError], 'Kafka sink source run and shutdown both failed');
      throw error;
    } finally {
      signal.removeEventListener('abort', onAbort);
      for (const remove of this.eventRemovers.splice(0)) remove();
    }
  }

  private async subscribe(subscription: SinkSubscription): Promise<void> {
    if (subscription.topicPattern !== undefined) {
      await this.consumer.subscribe({
        topic: new RegExp(`^(?!${INTERNAL_TOPICS}$)(?:${subscription.topicPattern})$`),
        fromBeginning: this.fromBeginning,
      });
      return;
    }
    if (subscription.topics.length === 0) throw new ConnectDataError('Kafka sink subscription requires at least one topic');
    await this.consumer.subscribe({ topics: [...subscription.topics], fromBeginning: this.fromBeginning });
  }

  private installLifecycleHandlers(handlers: SinkRecordSourceHandlers): void {
    this.eventRemovers.push(this.consumer.on(this.consumer.events.REBALANCING, () => {
      void this.enqueueLifecycle(() => this.revokeAssignment(handlers, 'revoked')).catch(() => undefined);
    }));
    this.eventRemovers.push(this.consumer.on(this.consumer.events.GROUP_JOIN, ({ payload }) => {
      void this.enqueueLifecycle(async () => {
        // KafkaJS emits no REBALANCING event when the coordinator forgot this member or the consumer restarted.
        await this.revokeAssignment(handlers, 'lost');
        const assigned = Object.entries(payload.memberAssignment)
          .flatMap(([topic, partitions]) => partitions.map((partition) => Object.freeze({ topic, partition })))
          .sort(comparePartitions);
        if (assigned.length > 0) await handlers.onPartitionsAssigned(Object.freeze(assigned));
        for (const partition of assigned) this.assignment.set(partitionKey(partition), partition);
      }).catch(() => undefined);
    }));
  }

  private async revokeAssignment(handlers: SinkRecordSourceHandlers, reason: 'revoked' | 'lost'): Promise<void> {
    const revoked = [...this.assignment.values()];
    this.assignment.clear();
    if (revoked.length === 0) return;
    this.revocation = reason;
    try {
      await handlers.onPartitionsRevoked(Object.freeze(revoked));
    } finally {
      this.revocation = 'none';
    }
  }

  private async handleBatch(
    payload: EachBatchPayload,
    handlers: SinkRecordSourceHandlers,
    signal: AbortSignal,
  ): Promise<void> {
    try {
      await this.enqueueLifecycle(async () => {
        if (this.hasRunError) throw this.runError;
        if (signal.aborted || !payload.isRunning() || payload.isStale() || payload.batch.messages.length === 0) return;
        await this.processWithHeartbeats(payload, handlers);
        if (!signal.aborted && payload.isRunning() && !payload.isStale()) {
          for (const message of payload.batch.messages) payload.resolveOffset(message.offset);
        }
      });
    } catch (error) {
      this.failUnlessGroupError(error);
      throw error;
    }
  }

  private async processWithHeartbeats(payload: EachBatchPayload, handlers: SinkRecordSourceHandlers): Promise<void> {
    const batchSignal = new AbortController();
    let heartbeatError: unknown;
    let heartbeatOperation = Promise.resolve();
    const heartbeatTimer = setInterval(() => {
      heartbeatOperation = heartbeatOperation.then(() => payload.heartbeat()).catch((error: unknown) => {
        if (heartbeatError !== undefined) return;
        heartbeatError = error;
        if (!isGroupError(error)) this.fail(error);
        else {
          this.groupErrors.add(error);
          batchSignal.abort(error);
        }
      });
    }, this.heartbeatIntervalMs);
    try {
      const { topic, partition, messages } = payload.batch;
      const records: SinkRecord[] = [];
      const skippedRecords: SinkRecord[] = [];
      for (const message of messages) {
        const raw = rawSinkRecord(topic, partition, message);
        const record = await this.toSinkRecord(raw, message, handlers);
        if (record === undefined) skippedRecords.push(raw);
        else records.push(record);
      }
      await handlers.processRecords(Object.freeze(records), {
        signal: batchSignal.signal,
        ...(skippedRecords.length === 0 ? {} : { skippedRecords: Object.freeze(skippedRecords) }),
      });
    } finally {
      clearInterval(heartbeatTimer);
      await heartbeatOperation;
    }
    if (heartbeatError !== undefined) throw heartbeatError;
  }

  private async toSinkRecord(
    raw: SinkRecord,
    message: KafkaMessage,
    handlers: SinkRecordSourceHandlers,
  ): Promise<SinkRecord | undefined> {
    const convert = async <T>(stage: ConnectConversionStage, operation: () => Promise<T>) =>
      handlers.convert === undefined ? { value: await operation() } : handlers.convert(raw, stage, operation);
    const key = await convert('KEY_CONVERTER', () => toConnectDataAsync(this.keyConverter, raw.topic, message.key));
    if (key === undefined) return undefined;
    const value = await convert('VALUE_CONVERTER', () => toConnectDataAsync(this.valueConverter, raw.topic, message.value));
    if (value === undefined) return undefined;
    const headers = await convert('HEADER_CONVERTER', () => readHeaders(raw.topic, message, this.headerConverter));
    if (headers === undefined) return undefined;
    return raw.newRecord(
      raw.topic, raw.kafkaPartition, key.value.schema, key.value.value, value.value.schema, value.value.value,
      raw.timestamp, headers.value,
    );
  }

  private enqueueLifecycle(operation: () => Promise<void>): Promise<void> {
    const next = this.lifecycle.then(operation);
    this.lifecycle = next.catch((error: unknown) => {
      this.failUnlessGroupError(error);
    });
    return next;
  }

  private failUnlessGroupError(error: unknown): void {
    // KafkaJS rejoins the group or restarts the consumer, which then reads the uncommitted batch again.
    if (error instanceof Error && this.groupErrors.has(error)) return;
    this.fail(error);
  }

  private fail(error: unknown): void {
    this.captureError(error);
    void this.stop().catch(() => undefined);
  }

  private captureError(error: unknown): void {
    if (!this.hasRunError) {
      this.runError = error;
      this.hasRunError = true;
    }
  }

  private async closeResources(): Promise<void> {
    const errors: unknown[] = [];
    await this.stop().catch((error: unknown) => errors.push(error));
    if (this.runRequested) await this.consumer.stop().catch((error: unknown) => errors.push(error));
    if (this.connectionAttempted) {
      await this.consumer.disconnect().catch((error: unknown) => errors.push(error));
    }
    const converters = new Set<unknown>([this.keyConverter, this.valueConverter, this.headerConverter]);
    for (const converter of converters) {
      if (converter === undefined || converter === null || typeof converter !== 'object' ||
        !('close' in converter) || typeof converter.close !== 'function') continue;
      try {
        converter.close();
      } catch (error) {
        errors.push(error);
      }
    }
    if (errors.length > 0) throw new AggregateError(errors, 'Could not close Kafka sink record source');
  }
}

function rawSinkRecord(topic: string, partition: number, message: KafkaMessage): SinkRecord {
  const offset = parseOffset(message.offset);
  const timestamp = parseTimestamp(message.timestamp);
  const timestampType: SinkTimestampType = timestamp === null
    ? 'NO_TIMESTAMP_TYPE'
    : (message.attributes & 0x08) === 0 ? 'CREATE_TIME' : 'LOG_APPEND_TIME';
  return new SinkRecord({
    topic,
    kafkaPartition: partition,
    keySchema: message.key === null ? null : Schema.BYTES_SCHEMA,
    key: message.key,
    valueSchema: message.value === null ? null : Schema.BYTES_SCHEMA,
    value: message.value,
    kafkaOffset: offset,
    timestamp,
    timestampType,
    headers: rawHeaders(message).map(([key, value]) => ({
      key, schema: value === null ? null : Schema.BYTES_SCHEMA, value,
    })),
    originalTopic: topic,
    originalKafkaPartition: partition,
    originalKafkaOffset: offset,
  });
}

function rawHeaders(message: KafkaMessage): readonly (readonly [string, Uint8Array | null])[] {
  return Object.entries(message.headers ?? {}).flatMap(([key, value]) =>
    (Array.isArray(value) ? value : [value]).map((member) => [key, toBytes(member)] as const));
}

async function readHeaders(topic: string, message: KafkaMessage, converter: HeaderConverter): Promise<readonly RecordHeader[]> {
  const headers: RecordHeader[] = [];
  for (const [key, value] of rawHeaders(message)) {
    const decoded = await toConnectHeaderAsync(converter, topic, key, value);
    headers.push(Object.freeze({ key, schema: decoded.schema, value: decoded.value }));
  }
  return Object.freeze(headers);
}

function toBytes(value: Buffer | string | undefined): Uint8Array | null {
  if (value === undefined) return null;
  return typeof value === 'string' ? Buffer.from(value, 'utf8') : value;
}

const INTERNAL_TOPICS = '(?:__consumer_offsets|__transaction_state|__share_group_state)';
const REJOIN_ERROR_TYPES = new Set(['REBALANCE_IN_PROGRESS', 'ILLEGAL_GENERATION', 'UNKNOWN_MEMBER_ID']);

/** Whether KafkaJS recovers from a heartbeat or commit failure by rejoining the group or reconnecting. */
function isGroupError(error: unknown): error is Error {
  if (!(error instanceof Error) || !error.name.startsWith('KafkaJS')) return false;
  if (error.name === 'KafkaJSNumberOfRetriesExceeded') return isGroupError(error.cause);
  return ('retriable' in error && error.retriable === true) ||
    ('type' in error && REJOIN_ERROR_TYPES.has(String(error.type)));
}

function parseOffset(offset: string): bigint {
  if (!/^\d+$/.test(offset)) throw new ConnectDataError(`Kafka record offset ${offset} is invalid`);
  return BigInt(offset);
}

function parseTimestamp(timestamp: string): number | null {
  if (!/^-?\d+$/.test(timestamp)) return null;
  const value = BigInt(timestamp);
  if (value < 0n || value > BigInt(Number.MAX_SAFE_INTEGER)) return null;
  return Number(value);
}

function partitionKey(partition: TopicPartition): string {
  return JSON.stringify([partition.topic, partition.partition]);
}

function comparePartitions(left: TopicPartition, right: TopicPartition): number {
  if (left.topic !== right.topic) return left.topic < right.topic ? -1 : 1;
  return left.partition - right.partition;
}

function groupPartitions(partitions: readonly TopicPartition[]): Array<{ topic: string; partitions: number[] }> {
  const grouped = new Map<string, number[]>();
  for (const partition of partitions) {
    const members = grouped.get(partition.topic) ?? [];
    members.push(partition.partition);
    grouped.set(partition.topic, members);
  }
  return [...grouped].map(([topic, topicPartitions]) => ({ topic, partitions: topicPartitions }));
}

function validateHeartbeatInterval(value: number): void {
  if (!Number.isSafeInteger(value) || value < 1 || value > 2_147_483_647) {
    throw new ConnectDataError('heartbeatIntervalMs must be an integer between 1 and 2147483647');
  }
}
