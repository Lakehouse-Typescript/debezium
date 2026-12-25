import { KafkaDelivery } from './kafka-delivery.js';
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
import { JsonConverter } from './converter.js';
import type { SourcePartition } from './connector.js';
import { canonicalSourcePartition, MemorySourceOffsetStore } from './offset-store.js';

const BARRIER_NAMESPACE = '\u0000debezium-typescript-internal';
const MAX_TIMER_DELAY_MS = 2_147_483_647;

export interface KafkaOffsetTopicCreationOptions {
  /** Positive partition count, or -1 to use the broker default. */
  readonly partitions?: number;
  /** Positive replication factor, or -1 to use the broker default. */
  readonly replicationFactor?: number;
}

export interface KafkaJsSourceOffsetStoreOptions {
  readonly kafka: KafkaConfig;
  readonly topic: string;
  readonly connectorName: string;
  readonly consumerConfig?: Omit<ConsumerConfig, 'groupId'>;
  readonly producerConfig?: ProducerConfig;
  /** Creates the compacted topic when it is absent. Defaults match Kafka Connect's offset topic settings. */
  readonly createTopic?: KafkaOffsetTopicCreationOptions;
  readonly snapshotTimeoutMs?: number;
}

interface PersistedOffset {
  readonly key: Buffer;
  readonly value: Buffer;
}

/** Stores source offsets in the compacted Kafka topic format used by Kafka Connect. */
export class KafkaJsSourceOffsetStore extends MemorySourceOffsetStore {
  private readonly kafka: Kafka;
  private readonly topic: string;
  private readonly connectorName: string;
  private readonly createTopic: KafkaOffsetTopicCreationOptions | undefined;
  private readonly snapshotTimeoutMs: number;
  private readonly keyConverter = new JsonConverter({ schemasEnable: false });
  private readonly valueConverter = new JsonConverter({ schemasEnable: false });
  private readonly admin: Admin;
  private readonly delivery = new KafkaDelivery();
  private readonly producer: Producer;
  private readonly consumer: Consumer;
  private readonly persisted = new Map<string, PersistedOffset>();
  private adminConnected = false;
  private producerConnected = false;
  private consumerConnected = false;
  private consumerRunning = false;
  private snapshotBarrierId: string | undefined;
  private readonly snapshotPartitions = new Set<number>();
  private readonly reachedSnapshotPartitions = new Set<number>();
  private resolveSnapshot: (() => void) | undefined;
  private rejectSnapshot: ((error: unknown) => void) | undefined;
  private removeCrashListener: (() => void) | undefined;
  private resourceCloseOperation: Promise<void> | null = null;

  private constructor(options: KafkaJsSourceOffsetStoreOptions) {
    super();
    validateOptions(options);
    this.kafka = new Kafka(options.kafka);
    this.topic = options.topic;
    this.connectorName = options.connectorName;
    this.createTopic = options.createTopic;
    this.snapshotTimeoutMs = options.snapshotTimeoutMs ?? 30_000;
    this.admin = this.kafka.admin();
    this.producer = this.kafka.producer(this.delivery.config(options.producerConfig));
    this.consumer = this.kafka.consumer({
      ...options.consumerConfig,
      groupId: `dbzts-offset-reader-${randomUUID()}`,
    });
  }

  static async open(options: KafkaJsSourceOffsetStoreOptions): Promise<KafkaJsSourceOffsetStore> {
    const store = new KafkaJsSourceOffsetStore(options);
    try {
      await store.initialize();
      return store;
    } catch (error) {
      const closeError = await store.close().then(() => undefined, (failure: unknown) => failure);
      if (closeError !== undefined) {
        throw new AggregateError([error, closeError], 'Could not open Kafka source offset store');
      }
      throw error;
    }
  }

  protected override async persist(): Promise<void> {
    if (!this.producerConnected) throw new ConnectDataError('Kafka source offset store is not connected');
    const current = new Map<string, PersistedOffset>();
    for (const [partitionKey, entry] of this.offsets) {
      const key = this.keyConverter.fromConnectData(this.topic, null, [this.connectorName, entry.partition]);
      const value = this.valueConverter.fromConnectData(this.topic, null, entry.offset);
      if (key === null || value === null) throw new ConnectDataError('Kafka source offset records must have key and value data');
      current.set(partitionKey, { key: Buffer.from(key), value: Buffer.from(value) });
    }

    const messages: Array<{ key: Buffer; value: Buffer | null }> = [];
    for (const [partitionKey, previous] of this.persisted) {
      if (!current.has(partitionKey)) messages.push({ key: previous.key, value: null });
    }
    for (const [partitionKey, next] of current) {
      const previous = this.persisted.get(partitionKey);
      if (previous === undefined || !previous.value.equals(next.value)) {
        messages.push({ key: next.key, value: next.value });
      }
    }
    if (messages.length === 0) return;

    try {
      await this.delivery.send(this.producer, { topic: this.topic, messages });
    } catch (error) {
      throw new ConnectDataError(`Could not commit source offsets to Kafka topic ${this.topic}`, { cause: error });
    }
    this.persisted.clear();
    for (const [partitionKey, entry] of current) this.persisted.set(partitionKey, entry);
  }

  protected override closeStorage(): Promise<void> {
    return this.closeKafkaResources();
  }

  private async initialize(): Promise<void> {
    await this.admin.connect();
    this.adminConnected = true;
    const topics = await this.admin.listTopics();
    if (!topics.includes(this.topic)) {
      if (this.createTopic === undefined) {
        throw new ConnectDataError(`Kafka offset topic ${this.topic} does not exist`);
      }
      await this.admin.createTopics({
        waitForLeaders: true,
        topics: [{
          topic: this.topic,
          numPartitions: this.createTopic.partitions ?? 25,
          replicationFactor: this.createTopic.replicationFactor ?? 3,
          configEntries: [{ name: 'cleanup.policy', value: 'compact' }],
        }],
      });
    }

    const partitions = await fetchTopicOffsets(this.admin, this.topic);
    if (partitions.length === 0) throw new ConnectDataError(`Kafka offset topic ${this.topic} has no partitions`);
    for (const partition of partitions) this.snapshotPartitions.add(partition.partition);

    await this.producer.connect();
    this.producerConnected = true;
    await this.consumer.connect();
    this.consumerConnected = true;
    await this.consumer.subscribe({ topic: this.topic, fromBeginning: true });

    const barrierId = randomUUID();
    this.snapshotBarrierId = barrierId;
    const snapshotReady = new Promise<void>((resolve, reject) => {
      this.resolveSnapshot = resolve;
      this.rejectSnapshot = reject;
    });
    void snapshotReady.catch(() => undefined);
    this.removeCrashListener = this.consumer.on(this.consumer.events.CRASH, ({ payload }) => {
      if (!payload.restart) this.rejectSnapshot?.(payload.error);
    });

    this.consumerRunning = true;
    const runOperation = this.consumer.run({
      autoCommit: false,
      partitionsConsumedConcurrently: 1,
      eachMessage: async ({ partition, message }) => this.readSnapshotRecord(partition, message.key, message.value),
    });
    void runOperation.catch((error: unknown) => this.rejectSnapshot?.(error));

    let snapshotError: unknown;
    let snapshotFailed = false;
    try {
      const key = this.keyConverter.fromConnectData(this.topic, null, [BARRIER_NAMESPACE, 'snapshot']);
      const value = this.valueConverter.fromConnectData(this.topic, null, { barrierId });
      if (key === null || value === null) throw new ConnectDataError('Kafka offset snapshot barrier was not serialized');
      await this.delivery.send(this.producer, {
        topic: this.topic,
        messages: [...this.snapshotPartitions].map((partition) => ({
          key: Buffer.from(key),
          value: Buffer.from(value),
          partition,
        })),
      });
      await waitForSnapshot(snapshotReady, this.snapshotTimeoutMs, this.topic);
      this.capturePersistedOffsets();
    } catch (error) {
      snapshotError = error;
      snapshotFailed = true;
    }
    const stopError = await this.consumer.stop().then(() => undefined, (error: unknown) => error);
    this.consumerRunning = false;
    const runError = await runOperation.then(() => undefined, (error: unknown) => error);
    this.removeCrashListener?.();
    this.removeCrashListener = undefined;
    if (snapshotFailed && stopError !== undefined) {
      throw new AggregateError([snapshotError, stopError], 'Kafka offset snapshot and consumer shutdown both failed');
    }
    if (snapshotFailed) throw snapshotError;
    if (stopError !== undefined) throw stopError;
    if (runError !== undefined) throw runError;
  }

  private readSnapshotRecord(partition: number, keyBytes: Buffer | null, valueBytes: Buffer | null): void {
    if (keyBytes === null) return;
    const key = this.keyConverter.toConnectData(this.topic, keyBytes).value;
    if (!Array.isArray(key)) return;

    if (key.length === 2 && key[0] === BARRIER_NAMESPACE && key[1] === 'snapshot') {
      const value = this.valueConverter.toConnectData(this.topic, valueBytes).value;
      if (isRecord(value) && value['barrierId'] === this.snapshotBarrierId && this.snapshotPartitions.has(partition)) {
        this.reachedSnapshotPartitions.add(partition);
        if (this.reachedSnapshotPartitions.size === this.snapshotPartitions.size) this.resolveSnapshot?.();
      }
      return;
    }
    if (key.length !== 2 || key[0] !== this.connectorName) return;

    const sourcePartition = key[1];
    if (!isSourcePartition(sourcePartition)) {
      throw new ConnectDataError(`Kafka offset topic ${this.topic} contains an invalid partition for ${this.connectorName}`);
    }
    const partitionKey = canonicalSourcePartition(sourcePartition);
    if (valueBytes === null) {
      this.offsets.delete(partitionKey);
      return;
    }
    const sourceOffset = this.valueConverter.toConnectData(this.topic, valueBytes).value;
    if (!isRecord(sourceOffset)) {
      throw new ConnectDataError(`Kafka offset topic ${this.topic} contains an invalid offset for ${this.connectorName}`);
    }
    this.offsets.set(partitionKey, {
      partition: structuredClone(sourcePartition),
      offset: structuredClone(sourceOffset),
    });
  }

  private capturePersistedOffsets(): void {
    this.persisted.clear();
    for (const [partitionKey, entry] of this.offsets) {
      const key = this.keyConverter.fromConnectData(this.topic, null, [this.connectorName, entry.partition]);
      const value = this.valueConverter.fromConnectData(this.topic, null, entry.offset);
      if (key === null || value === null) throw new ConnectDataError('Kafka source offset records must have key and value data');
      this.persisted.set(partitionKey, { key: Buffer.from(key), value: Buffer.from(value) });
    }
  }

  private closeKafkaResources(): Promise<void> {
    if (this.resourceCloseOperation !== null) return this.resourceCloseOperation;
    this.resourceCloseOperation = (async () => {
      const errors: unknown[] = [];
      this.removeCrashListener?.();
      this.removeCrashListener = undefined;
      if (this.consumerRunning) {
        await this.consumer.stop().catch((error: unknown) => errors.push(error));
        this.consumerRunning = false;
      }
      if (this.consumerConnected) {
        await this.consumer.disconnect().catch((error: unknown) => errors.push(error));
        this.consumerConnected = false;
      }
      if (this.producerConnected) {
        await this.producer.disconnect().catch((error: unknown) => errors.push(error));
        this.producerConnected = false;
      }
      if (this.adminConnected) {
        await this.admin.disconnect().catch((error: unknown) => errors.push(error));
        this.adminConnected = false;
      }
      if (errors.length > 0) throw new AggregateError(errors, 'Could not close Kafka source offset store resources');
    })();
    return this.resourceCloseOperation;
  }
}

function validateOptions(options: KafkaJsSourceOffsetStoreOptions): void {
  if (typeof options.topic !== 'string' || options.topic.trim().length === 0) {
    throw new ConnectDataError('Kafka source offset topic must be a non-empty string');
  }
  if (typeof options.connectorName !== 'string' || options.connectorName.trim().length === 0) {
    throw new ConnectDataError('Kafka source offset connector name must be a non-empty string');
  }
  const timeout = options.snapshotTimeoutMs ?? 30_000;
  if (!Number.isSafeInteger(timeout) || timeout < 1 || timeout > MAX_TIMER_DELAY_MS) {
    throw new ConnectDataError(`Kafka offset snapshot timeout must be between 1 and ${MAX_TIMER_DELAY_MS} ms`);
  }
  if (options.createTopic !== undefined) {
    const partitions = options.createTopic.partitions ?? 25;
    const replicationFactor = options.createTopic.replicationFactor ?? 3;
    if (!Number.isSafeInteger(partitions) || (partitions < 1 && partitions !== -1)) {
      throw new ConnectDataError('Kafka offset topic partition count must be a positive safe integer or -1');
    }
    if (!Number.isSafeInteger(replicationFactor)
      || (replicationFactor < 1 && replicationFactor !== -1)
      || replicationFactor > 32_767) {
      throw new ConnectDataError('Kafka offset topic replication factor must be a positive short integer or -1');
    }
  }
}

function isSourcePartition(value: unknown): value is SourcePartition {
  if (!isRecord(value)) return false;
  return Object.values(value).every((member) => member === null || ['string', 'number', 'boolean', 'bigint'].includes(typeof member));
}

function isRecord(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value) || value instanceof Uint8Array) return false;
  const prototype = Object.getPrototypeOf(value) as unknown;
  return prototype === Object.prototype || prototype === null;
}

async function waitForSnapshot(snapshotReady: Promise<void>, timeoutMs: number, topic: string): Promise<void> {
  let timer: NodeJS.Timeout;
  const timeout = new Promise<never>((_resolve, reject) => {
    timer = setTimeout(() => reject(new ConnectDataError(`Timed out reading Kafka offset topic ${topic}`)), timeoutMs);
  });
  try {
    await Promise.race([snapshotReady, timeout]);
  } finally {
    clearTimeout(timer!);
  }
}
