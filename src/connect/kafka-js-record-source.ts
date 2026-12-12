import {
  Kafka,
  type Consumer,
  type ConsumerConfig,
  type EachBatchPayload,
  type KafkaConfig,
  type KafkaMessage,
} from 'kafkajs';
import { ConnectDataError } from './data.js';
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
import type { RecordHeader } from './record.js';
import type { SinkRecordSource, SinkRecordSourceHandlers, SinkSubscription } from './sink-worker.js';
import { SinkRecord, type SinkTimestampType } from './sink-record.js';
import type { SinkPartitionOffset, TopicPartition } from './sink-connector.js';

export interface KafkaJsSinkRecordSourceOptions {
  readonly kafka: KafkaConfig;
  readonly consumer: ConsumerConfig;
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
    this.fromBeginning = options.fromBeginning ?? false;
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
    if (offsets.length === 0) return;
    await this.consumer.commitOffsets(offsets.map(({ partition, offset }) => ({
      topic: partition.topic,
      partition: partition.partition,
      offset: offset.offset.toString(),
      ...(offset.metadata === undefined ? {} : { metadata: offset.metadata }),
    })));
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
      await this.consumer.subscribe({ topic: new RegExp(subscription.topicPattern), fromBeginning: this.fromBeginning });
      return;
    }
    if (subscription.topics.length === 0) throw new ConnectDataError('Kafka sink subscription requires at least one topic');
    await this.consumer.subscribe({ topics: [...subscription.topics], fromBeginning: this.fromBeginning });
  }

  private installLifecycleHandlers(handlers: SinkRecordSourceHandlers): void {
    this.eventRemovers.push(this.consumer.on(this.consumer.events.REBALANCING, () => {
      void this.enqueueLifecycle(async () => {
        const revoked = [...this.assignment.values()];
        this.assignment.clear();
        if (revoked.length > 0) await handlers.onPartitionsRevoked(Object.freeze(revoked));
      }).catch(() => undefined);
    }));
    this.eventRemovers.push(this.consumer.on(this.consumer.events.GROUP_JOIN, ({ payload }) => {
      void this.enqueueLifecycle(async () => {
        const assigned = Object.entries(payload.memberAssignment)
          .flatMap(([topic, partitions]) => partitions.map((partition) => Object.freeze({ topic, partition })))
          .sort(comparePartitions);
        if (assigned.length > 0) await handlers.onPartitionsAssigned(Object.freeze(assigned));
        this.assignment.clear();
        for (const partition of assigned) this.assignment.set(partitionKey(partition), partition);
      }).catch(() => undefined);
    }));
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
        const records = await Promise.all(payload.batch.messages.map((message) => this.toSinkRecord(
          payload.batch.topic,
          payload.batch.partition,
          message,
        )));
        await this.processWithHeartbeats(records, payload, handlers);
        if (!signal.aborted && payload.isRunning() && !payload.isStale()) {
          for (const message of payload.batch.messages) payload.resolveOffset(message.offset);
        }
      });
    } catch (error) {
      this.fail(error);
      throw error;
    }
  }

  private async processWithHeartbeats(
    records: readonly SinkRecord[],
    payload: EachBatchPayload,
    handlers: SinkRecordSourceHandlers,
  ): Promise<void> {
    let heartbeatError: unknown;
    let heartbeatOperation = Promise.resolve();
    const heartbeatTimer = setInterval(() => {
      heartbeatOperation = heartbeatOperation.then(() => payload.heartbeat()).catch((error: unknown) => {
        heartbeatError ??= error;
        this.fail(error);
      });
    }, this.heartbeatIntervalMs);
    try {
      await handlers.processRecords(Object.freeze([...records]));
    } finally {
      clearInterval(heartbeatTimer);
      await heartbeatOperation;
    }
    if (heartbeatError !== undefined) throw heartbeatError;
  }

  private async toSinkRecord(topic: string, partition: number, message: KafkaMessage): Promise<SinkRecord> {
    const offset = parseOffset(message.offset);
    const [key, value, headers] = await Promise.all([
      toConnectDataAsync(this.keyConverter, topic, message.key),
      toConnectDataAsync(this.valueConverter, topic, message.value),
      readHeaders(topic, message, this.headerConverter),
    ]);
    const timestamp = parseTimestamp(message.timestamp);
    const timestampType: SinkTimestampType = timestamp === null
      ? 'NO_TIMESTAMP_TYPE'
      : (message.attributes & 0x08) === 0 ? 'CREATE_TIME' : 'LOG_APPEND_TIME';
    return new SinkRecord({
      topic,
      kafkaPartition: partition,
      keySchema: key.schema,
      key: key.value,
      valueSchema: value.schema,
      value: value.value,
      kafkaOffset: offset,
      timestamp,
      timestampType,
      headers,
      originalTopic: topic,
      originalKafkaPartition: partition,
      originalKafkaOffset: offset,
    });
  }

  private enqueueLifecycle(operation: () => Promise<void>): Promise<void> {
    const next = this.lifecycle.then(operation);
    this.lifecycle = next.catch((error: unknown) => {
      this.fail(error);
    });
    return next;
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

async function readHeaders(topic: string, message: KafkaMessage, converter: HeaderConverter): Promise<readonly RecordHeader[]> {
  const rawHeaders = message.headers;
  if (rawHeaders === undefined) return Object.freeze([]);
  const headers: RecordHeader[] = [];
  for (const [key, rawValue] of Object.entries(rawHeaders)) {
    const values = Array.isArray(rawValue) ? rawValue : [rawValue];
    for (const value of values) {
      const decoded = await toConnectHeaderAsync(converter, topic, key, toBytes(value));
      headers.push(Object.freeze({ key, schema: decoded.schema, value: decoded.value }));
    }
  }
  return Object.freeze(headers);
}

function toBytes(value: Buffer | string | undefined): Uint8Array | null {
  if (value === undefined) return null;
  return typeof value === 'string' ? Buffer.from(value, 'utf8') : value;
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
