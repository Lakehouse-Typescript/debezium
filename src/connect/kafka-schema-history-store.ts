/// <reference lib="esnext.disposable" preserve="true" />
import { randomUUID } from 'node:crypto';
import {
  Kafka,
  type Admin,
  type Consumer,
  type ConsumerConfig,
  type KafkaConfig,
  type Producer,
  type ProducerConfig,
} from 'kafkajs';
import { ConnectDataError } from './data.js';
import { fetchTopicOffsets } from './kafka-topic.js';
import {
  parseSchemaHistoryRecordValue,
  type SchemaHistoryRecord,
  type SchemaHistoryStore,
} from './schema-history.js';

const MAX_TIMER_DELAY_MS = 2_147_483_647;
const KAFKA_LONG_MAX = '9223372036854775807';

export interface KafkaJsSchemaHistoryStoreOptions {
  readonly kafka: KafkaConfig;
  readonly topic: string;
  readonly consumerConfig?: Omit<ConsumerConfig, 'groupId'>;
  readonly producerConfig?: ProducerConfig;
  readonly replicationFactor?: number;
  readonly createTopicTimeoutMs?: number;
  readonly recoveryPollIntervalMs?: number;
  readonly recoveryAttempts?: number;
  /** Direct TypeScript timeout override. Defaults to recoveryPollIntervalMs multiplied by recoveryAttempts. */
  readonly recoveryTimeoutMs?: number;
}

/** Stores Java-shaped Debezium schema history records in a single Kafka topic partition. */
export class KafkaJsSchemaHistoryStore implements SchemaHistoryStore {
  private readonly kafka: Kafka;
  private readonly topic: string;
  private readonly replicationFactor: number;
  private readonly createTopicTimeoutMs: number;
  private readonly recoveryTimeoutMs: number;
  private readonly admin: Admin;
  private readonly producer: Producer;
  private readonly consumerConfig: Omit<ConsumerConfig, 'groupId'> | undefined;
  private consumer: Consumer | null = null;
  private records: SchemaHistoryRecord[] | null = null;
  private loadOperation: Promise<readonly SchemaHistoryRecord[]> | null = null;
  private writes: Promise<void> = Promise.resolve();
  private adminConnected = false;
  private producerConnected = false;
  private consumerConnected = false;
  private consumerRunning = false;
  private removeCrashListener: (() => void) | undefined;
  private closeOperation: Promise<void> | null = null;
  private closed = false;

  constructor(options: KafkaJsSchemaHistoryStoreOptions) {
    validateOptions(options);
    this.kafka = new Kafka(options.kafka);
    this.topic = options.topic;
    this.replicationFactor = options.replicationFactor ?? 1;
    this.createTopicTimeoutMs = options.createTopicTimeoutMs ?? 30_000;
    this.recoveryTimeoutMs = options.recoveryTimeoutMs ??
      (options.recoveryPollIntervalMs ?? 100) * (options.recoveryAttempts ?? 100);
    this.consumerConfig = options.consumerConfig;
    this.admin = this.kafka.admin();
    this.producer = this.kafka.producer(options.producerConfig);
  }

  load(): Promise<readonly SchemaHistoryRecord[]> {
    this.assertOpen();
    if (this.records !== null) return Promise.resolve(Object.freeze([...this.records]));
    if (this.loadOperation !== null) return this.loadOperation;
    this.loadOperation = this.initializeAndRecover();
    return this.loadOperation;
  }

  async append(record: SchemaHistoryRecord): Promise<void> {
    await this.load();
    this.assertOpen();
    const value = JSON.stringify(record);
    if (value === undefined) throw new ConnectDataError('Schema history record cannot be serialized as JSON');
    const operation = this.writes.then(async () => {
      if (!this.producerConnected) throw new ConnectDataError('Kafka schema history producer is not connected');
      await this.producer.send({
        topic: this.topic,
        acks: -1,
        messages: [{ partition: 0, key: null, value }],
      });
      this.records!.push(record);
    });
    this.writes = operation.then(() => undefined, () => undefined);
    await operation;
  }

  close(): Promise<void> {
    if (this.closeOperation !== null) return this.closeOperation;
    this.closed = true;
    this.closeOperation = (async () => {
      await this.loadOperation?.then(() => undefined, () => undefined);
      await this.writes;
      const errors: unknown[] = [];
      if (this.consumer !== null) {
        if (this.consumerRunning) {
          await this.consumer.stop().catch((error: unknown) => errors.push(error));
          this.consumerRunning = false;
        }
        if (this.consumerConnected) {
          await this.consumer.disconnect().catch((error: unknown) => errors.push(error));
          this.consumerConnected = false;
        }
        this.consumer = null;
      }
      if (this.producerConnected) {
        await this.producer.disconnect().catch((error: unknown) => errors.push(error));
        this.producerConnected = false;
      }
      if (this.adminConnected) {
        await this.admin.disconnect().catch((error: unknown) => errors.push(error));
        this.adminConnected = false;
      }
      if (errors.length > 0) throw new AggregateError(errors, 'Could not close Kafka schema history resources');
    })();
    return this.closeOperation;
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  private async initializeAndRecover(): Promise<readonly SchemaHistoryRecord[]> {
    await this.admin.connect();
    this.adminConnected = true;
    const topics = await this.admin.listTopics();
    if (!topics.includes(this.topic)) {
      await this.admin.createTopics({
        waitForLeaders: true,
        timeout: this.createTopicTimeoutMs,
        topics: [{
          topic: this.topic,
          numPartitions: 1,
          replicationFactor: this.replicationFactor,
          configEntries: [
            { name: 'cleanup.policy', value: 'delete' },
            { name: 'retention.ms', value: KAFKA_LONG_MAX },
            { name: 'retention.bytes', value: '-1' },
          ],
        }],
      });
    }
    const partitions = await fetchTopicOffsets(this.admin, this.topic);
    const partition = partitions.find((entry) => entry.partition === 0);
    if (partition === undefined) throw new ConnectDataError(`Kafka schema history topic ${this.topic} has no partition 0`);
    const firstOffset = BigInt(partition.low);
    const endOffset = BigInt(partition.high);
    if (firstOffset > 0n) {
      throw new ConnectDataError(`Kafka schema history topic ${this.topic} no longer contains its first record`);
    }
    await this.producer.connect();
    this.producerConnected = true;
    if (endOffset === firstOffset) {
      this.records = [];
      return Object.freeze([]);
    }
    const records = await this.recoverPartition(endOffset);
    this.records = [...records];
    return Object.freeze([...records]);
  }

  private async recoverPartition(endOffset: bigint): Promise<readonly SchemaHistoryRecord[]> {
    const consumer = this.kafka.consumer({
      ...this.consumerConfig,
      groupId: `dbzts-schema-history-${randomUUID()}`,
    });
    this.consumer = consumer;
    await consumer.connect();
    this.consumerConnected = true;
    await consumer.subscribe({ topic: this.topic, fromBeginning: true });
    const records: SchemaHistoryRecord[] = [];
    let resolveRead: (() => void) | undefined;
    let rejectRead: ((error: unknown) => void) | undefined;
    let timer: NodeJS.Timeout | undefined;
    const readComplete = new Promise<void>((resolve, reject) => {
      resolveRead = resolve;
      rejectRead = reject;
    });
    void readComplete.catch(() => undefined);
    const resetRecoveryTimeout = (): void => {
      if (timer !== undefined) clearTimeout(timer);
      timer = setTimeout(() => rejectRead?.(new ConnectDataError(
        `Timed out recovering Kafka schema history topic ${this.topic}`,
      )), this.recoveryTimeoutMs);
    };
    this.removeCrashListener = consumer.on(consumer.events.CRASH, ({ payload }) => {
      if (!payload.restart) rejectRead?.(payload.error);
    });
    this.consumerRunning = true;
    const runOperation = consumer.run({
      autoCommit: false,
      partitionsConsumedConcurrently: 1,
      eachMessage: async ({ topic, partition, message }) => {
        if (topic !== this.topic || partition !== 0) return;
        resetRecoveryTimeout();
        if (message.value !== null) {
          let value: unknown;
          try {
            value = JSON.parse(message.value.toString('utf8'));
          } catch (error) {
            throw new ConnectDataError(`Kafka schema history topic ${this.topic} contains invalid JSON`, { cause: error });
          }
          records.push(parseSchemaHistoryRecordValue(value, `Kafka topic ${this.topic}`));
        }
        if (BigInt(message.offset) + 1n >= endOffset) resolveRead?.();
      },
    });
    void runOperation.catch((error: unknown) => rejectRead?.(error));

    resetRecoveryTimeout();
    let readError: unknown;
    let readFailed = false;
    try {
      await readComplete;
    } catch (error) {
      readFailed = true;
      readError = error;
    }
    if (timer !== undefined) clearTimeout(timer);
    const cleanupErrors: unknown[] = [];
    await consumer.stop().catch((error: unknown) => cleanupErrors.push(error));
    this.consumerRunning = false;
    const runError = await runOperation.then(() => undefined, (error: unknown) => error);
    if (runError !== undefined && !readFailed) {
      readFailed = true;
      readError = runError;
    }
    this.removeCrashListener?.();
    this.removeCrashListener = undefined;
    await consumer.disconnect().catch((error: unknown) => cleanupErrors.push(error));
    this.consumerConnected = false;
    this.consumer = null;
    if (readFailed && cleanupErrors.length > 0) {
      throw new AggregateError([readError, ...cleanupErrors], 'Kafka schema history recovery and cleanup failed');
    }
    if (readFailed) throw readError;
    if (cleanupErrors.length > 0) throw new AggregateError(cleanupErrors, 'Could not close Kafka schema history consumer');
    return Object.freeze(records);
  }

  private assertOpen(): void {
    if (this.closed) throw new ConnectDataError('Kafka schema history store is closed');
  }
}

function validateOptions(options: KafkaJsSchemaHistoryStoreOptions): void {
  if (typeof options !== 'object' || options === null || Array.isArray(options)) {
    throw new ConnectDataError('Kafka schema history options must be an object');
  }
  if (!Array.isArray(options.kafka?.brokers) || options.kafka.brokers.length === 0) {
    throw new ConnectDataError('Kafka schema history requires at least one broker');
  }
  if (typeof options.topic !== 'string' || options.topic.trim().length === 0) {
    throw new ConnectDataError('Kafka schema history topic must be a non-empty string');
  }
  const replicationFactor = options.replicationFactor ?? 1;
  if (!Number.isSafeInteger(replicationFactor) || replicationFactor < 1 || replicationFactor > 32_767) {
    throw new ConnectDataError('Kafka schema history replication factor must be a positive short integer');
  }
  const createTimeout = options.createTopicTimeoutMs ?? 30_000;
  if (!Number.isSafeInteger(createTimeout) || createTimeout < 1 || createTimeout > MAX_TIMER_DELAY_MS) {
    throw new ConnectDataError(`Kafka schema history topic creation timeout must be between 1 and ${MAX_TIMER_DELAY_MS} ms`);
  }
  const pollInterval = options.recoveryPollIntervalMs ?? 100;
  if (!Number.isSafeInteger(pollInterval) || pollInterval < 1 || pollInterval > MAX_TIMER_DELAY_MS) {
    throw new ConnectDataError(`Kafka schema history recovery poll interval must be between 1 and ${MAX_TIMER_DELAY_MS} ms`);
  }
  const attempts = options.recoveryAttempts ?? 100;
  if (!Number.isSafeInteger(attempts) || attempts < 1) {
    throw new ConnectDataError('Kafka schema history recovery attempts must be a positive safe integer');
  }
  const timeout = options.recoveryTimeoutMs ?? pollInterval * attempts;
  if (!Number.isSafeInteger(timeout) || timeout < 1 || timeout > MAX_TIMER_DELAY_MS) {
    throw new ConnectDataError(`Kafka schema history recovery timeout must be between 1 and ${MAX_TIMER_DELAY_MS} ms`);
  }
}
