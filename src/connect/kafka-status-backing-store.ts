/// <reference lib="esnext.disposable" preserve="true" />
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
import { connectJsonInteger, JsonConverter } from './converter.js';

const DEFAULT_STATUS_TOPIC = 'connect-statuses';
const DEFAULT_STATUS_PARTITIONS = 5;
const DEFAULT_REPLICATION_FACTOR = 3;
const DEFAULT_SNAPSHOT_TIMEOUT_MS = 30_000;
const MAX_TIMER_DELAY_MS = 2_147_483_647;
const CONNECTOR_STATUS_PREFIX = 'status-connector-';
const TASK_STATUS_PREFIX = 'status-task-';
const TOPIC_STATUS_PREFIX = 'status-topic-';
const TOPIC_STATUS_SEPARATOR = ':connector-';

export type ConnectStatusState =
  | 'UNASSIGNED'
  | 'RUNNING'
  | 'PAUSED'
  | 'FAILED'
  | 'DESTROYED'
  | 'RESTARTING'
  | 'STOPPED';

export interface ConnectConnectorStatus {
  readonly connector: string;
  readonly state: ConnectStatusState;
  readonly workerId: string;
  readonly generation: number;
  readonly trace?: string;
  readonly version?: string;
}

export interface ConnectTaskStatus extends ConnectConnectorStatus {
  readonly taskId: number;
}

export interface ConnectTopicStatus {
  readonly topic: string;
  readonly connector: string;
  readonly task: number;
  readonly discoverTimestamp: number;
}

export interface KafkaStatusTopicCreationOptions {
  readonly partitions?: number;
  readonly replicationFactor?: number;
}

export interface KafkaJsConnectStatusBackingStoreOptions {
  readonly kafka: KafkaConfig;
  readonly topic?: string;
  readonly consumerConfig?: Omit<ConsumerConfig, 'groupId'>;
  readonly producerConfig?: ProducerConfig;
  /** Creates the compacted status topic when it is absent. */
  readonly createTopic?: KafkaStatusTopicCreationOptions;
  readonly snapshotTimeoutMs?: number;
}

export type ConnectStatusChange =
  | { readonly type: 'connector-status'; readonly status: ConnectConnectorStatus }
  | { readonly type: 'task-status'; readonly status: ConnectTaskStatus }
  | { readonly type: 'topic-status'; readonly status: ConnectTopicStatus }
  | { readonly type: 'connector-deleted'; readonly connector: string }
  | { readonly type: 'task-deleted'; readonly connector: string; readonly taskId: number }
  | { readonly type: 'topic-deleted'; readonly connector: string; readonly topic: string };

/** Kafka Connect 4.4 status backing store for connector, task, and active-topic state. */
export class KafkaJsConnectStatusBackingStore {
  private readonly kafka: Kafka;
  private readonly topic: string;
  private readonly createTopic: KafkaStatusTopicCreationOptions | undefined;
  private readonly snapshotTimeoutMs: number;
  private readonly converter = new JsonConverter({ schemasEnable: false });
  private readonly admin: Admin;
  private readonly delivery = new KafkaDelivery();
  private readonly producer: Producer;
  private readonly consumer: Consumer;
  private readonly connectorStatuses = new Map<string, ConnectConnectorStatus>();
  private readonly taskStatuses = new Map<string, ConnectTaskStatus>();
  private readonly topicStatuses = new Map<string, Map<string, ConnectTopicStatus>>();
  private readonly listeners = new Set<(change: ConnectStatusChange) => void>();
  private readonly writes = new AsyncMutex();
  private adminConnected = false;
  private producerConnected = false;
  private consumerConnected = false;
  private consumerRunning = false;
  private removeCrashListener: (() => void) | undefined;
  private runOperation: Promise<void> | undefined;
  private closeOperation: Promise<void> | undefined;
  private resourceCloseOperation: Promise<void> | undefined;
  private failure: unknown;
  private closed = false;

  private constructor(options: KafkaJsConnectStatusBackingStoreOptions) {
    validateOptions(options);
    this.kafka = new Kafka(options.kafka);
    this.topic = options.topic ?? DEFAULT_STATUS_TOPIC;
    this.createTopic = options.createTopic;
    this.snapshotTimeoutMs = options.snapshotTimeoutMs ?? DEFAULT_SNAPSHOT_TIMEOUT_MS;
    this.admin = this.kafka.admin();
    this.producer = this.kafka.producer(this.delivery.config(options.producerConfig));
    this.consumer = this.kafka.consumer({
      ...options.consumerConfig,
      groupId: `dbzts-status-reader-${randomUUID()}`,
    });
  }

  static async open(options: KafkaJsConnectStatusBackingStoreOptions): Promise<KafkaJsConnectStatusBackingStore> {
    const store = new KafkaJsConnectStatusBackingStore(options);
    try {
      await store.initialize();
      return store;
    } catch (error) {
      const closeError = await store.close().then(() => undefined, (failure: unknown) => failure);
      if (closeError !== undefined) {
        throw new AggregateError([error, closeError], 'Could not open Kafka Connect status backing store');
      }
      throw error;
    }
  }

  get topicName(): string {
    return this.topic;
  }

  getConnectorStatus(connector: string): ConnectConnectorStatus | null {
    this.assertOpen();
    return this.connectorStatuses.get(connector) ?? null;
  }

  getTaskStatus(connector: string, taskId: number): ConnectTaskStatus | null {
    this.assertOpen();
    return this.taskStatuses.get(taskStatusId(connector, taskId)) ?? null;
  }

  getTaskStatuses(connector: string): readonly ConnectTaskStatus[] {
    this.assertOpen();
    return Object.freeze([...this.taskStatuses.values()]
      .filter((status) => status.connector === connector)
      .sort((left, right) => left.taskId - right.taskId));
  }

  getConnectors(): readonly string[] {
    this.assertOpen();
    return Object.freeze([...this.connectorStatuses.keys()].sort());
  }

  getConnectorTopics(connector: string): readonly string[] {
    this.assertOpen();
    return Object.freeze([...(this.topicStatuses.get(connector)?.keys() ?? [])].sort());
  }

  subscribe(listener: (change: ConnectStatusChange) => void): () => void {
    this.assertOpen();
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  }

  async putConnectorStatus(status: ConnectConnectorStatus, safe = false): Promise<boolean> {
    validateConnectorStatus(status);
    this.assertOpen();
    return this.writes.run(async () => {
      const current = this.connectorStatuses.get(status.connector);
      if (safe && !canReplaceStatus(current, status)) return false;
      if (status.state === 'DESTROYED') {
        await this.tombstoneConnectorStatuses(status.connector);
        return true;
      }
      await this.send(connectorStatusKey(status.connector), this.serializeStatus(status));
      this.applyConnectorStatus(status);
      return true;
    });
  }

  async putTaskStatus(status: ConnectTaskStatus, safe = false): Promise<boolean> {
    validateTaskStatus(status);
    this.assertOpen();
    return this.writes.run(async () => {
      const current = this.taskStatuses.get(taskStatusId(status.connector, status.taskId));
      if (isStaleUnassignedTaskStatus(current, status)) return false;
      if (safe && !canReplaceStatus(current, status)) return false;
      if (status.state === 'DESTROYED') {
        await this.send(taskStatusKey(status.connector, status.taskId), null);
        this.applyTaskDeletion(status.connector, status.taskId);
        return true;
      }
      await this.send(taskStatusKey(status.connector, status.taskId), this.serializeStatus(status));
      this.applyTaskStatus(status);
      return true;
    });
  }

  async putTopicStatus(status: ConnectTopicStatus): Promise<void> {
    validateTopicStatus(status);
    this.assertOpen();
    await this.writes.run(async () => {
      const value = this.serializeValue({
        topic: {
          name: status.topic,
          connector: status.connector,
          task: status.task,
          discoverTimestamp: status.discoverTimestamp,
        },
      });
      await this.send(topicStatusKey(status.topic, status.connector), value);
      this.applyTopicStatus(status);
    });
  }

  async deleteConnectorStatus(connector: string): Promise<void> {
    validateName(connector, 'Connector name');
    this.assertOpen();
    await this.writes.run(async () => {
      await this.tombstoneConnectorStatuses(connector);
    });
  }

  async deleteTaskStatus(connector: string, taskId: number): Promise<void> {
    validateName(connector, 'Connector name');
    validateTaskId(taskId);
    this.assertOpen();
    await this.writes.run(async () => {
      await this.send(taskStatusKey(connector, taskId), null);
      this.applyTaskDeletion(connector, taskId);
    });
  }

  async deleteTopicStatus(connector: string, topic: string): Promise<void> {
    validateName(connector, 'Connector name');
    validateName(topic, 'Topic name');
    this.assertOpen();
    await this.writes.run(async () => {
      await this.send(topicStatusKey(topic, connector), null);
      this.applyTopicDeletion(connector, topic);
    });
  }

  close(): Promise<void> {
    if (this.closeOperation !== undefined) return this.closeOperation;
    this.closed = true;
    this.closeOperation = this.closeResources();
    return this.closeOperation;
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  private async initialize(): Promise<void> {
    await this.admin.connect();
    this.adminConnected = true;
    const topics = await this.admin.listTopics();
    if (!topics.includes(this.topic)) {
      if (this.createTopic === undefined) throw new ConnectDataError(`Kafka status topic ${this.topic} does not exist`);
      await this.admin.createTopics({
        waitForLeaders: true,
        topics: [{
          topic: this.topic,
          numPartitions: this.createTopic.partitions ?? DEFAULT_STATUS_PARTITIONS,
          replicationFactor: this.createTopic.replicationFactor ?? DEFAULT_REPLICATION_FACTOR,
          configEntries: [{ name: 'cleanup.policy', value: 'compact' }],
        }],
      });
    }
    const partitions = await fetchTopicOffsets(this.admin, this.topic);
    if (partitions.length < 1 || new Set(partitions.map((entry) => entry.partition)).size !== partitions.length) {
      throw new ConnectDataError(`Kafka status topic ${this.topic} must have at least one valid partition`);
    }

    await this.producer.connect();
    this.producerConnected = true;
    const barrierPrefix = `\u0000debezium-typescript-status-barrier-${randomUUID()}-`;
    const barrierPartitions = new Map(partitions.map((entry) => [`${barrierPrefix}${entry.partition}`, entry.partition]));
    const pendingPartitions = new Set(partitions.map((entry) => entry.partition));
    const snapshotReady = new Promise<void>((resolve, reject) => {
      this.resolveSnapshot = resolve;
      this.rejectSnapshot = reject;
    });
    void snapshotReady.catch(() => undefined);
    let barrierWritten = false;
    let snapshotError: unknown;
    let barrierCleanupError: unknown;
    try {
      await this.delivery.send(this.producer, {
        topic: this.topic,
        acks: -1,
        messages: [...barrierPartitions].map(([key, partition]) => ({ key, value: Buffer.from('snapshot'), partition })),
      });
      barrierWritten = true;
      await this.consumer.connect();
      this.consumerConnected = true;
      await this.consumer.subscribe({ topic: this.topic, fromBeginning: true });
      this.removeCrashListener = this.consumer.on(this.consumer.events.CRASH, ({ payload }) => {
        if (payload.restart) return;
        this.failure = payload.error;
        this.rejectSnapshot?.(payload.error);
      });

      this.consumerRunning = true;
      this.runOperation = this.consumer.run({
        autoCommit: true,
        partitionsConsumedConcurrently: 1,
        eachMessage: async ({ partition, message }) => {
          const key = message.key?.toString('utf8');
          if (key !== undefined && barrierPartitions.get(key) === partition && message.value !== null) {
            pendingPartitions.delete(partition);
            if (pendingPartitions.size === 0) this.resolveSnapshot?.();
            return;
          }
          this.readStatusRecord(message.key, message.value);
        },
      });
      void this.runOperation.catch((error: unknown) => {
        this.failure = error;
        this.rejectSnapshot?.(error);
      });
      await waitForSnapshot(snapshotReady, this.snapshotTimeoutMs, this.topic);
    } catch (error) {
      snapshotError = error;
    } finally {
      this.resolveSnapshot = undefined;
      this.rejectSnapshot = undefined;
      if (barrierWritten) {
        try {
          await this.delivery.send(this.producer, {
            topic: this.topic,
            acks: -1,
            messages: [...barrierPartitions].map(([key, partition]) => ({ key, value: null, partition })),
          });
        } catch (error) {
          barrierCleanupError = error;
        }
      }
    }
    if (snapshotError !== undefined && barrierCleanupError !== undefined) {
      throw new AggregateError([snapshotError, barrierCleanupError], `Could not read Kafka status topic ${this.topic}`);
    }
    if (snapshotError !== undefined) throw snapshotError;
    if (barrierCleanupError !== undefined) {
      throw new ConnectDataError(`Could not remove the Kafka status snapshot barrier from ${this.topic}`, { cause: barrierCleanupError });
    }
  }

  private resolveSnapshot: (() => void) | undefined;
  private rejectSnapshot: ((error: unknown) => void) | undefined;

  private readStatusRecord(keyBytes: Buffer | null, valueBytes: Buffer | null): void {
    if (keyBytes === null) return;
    const key = keyBytes.toString('utf8');
    if (key.startsWith('\u0000debezium-typescript-status-barrier-')) return;
    if (key.startsWith(CONNECTOR_STATUS_PREFIX)) {
      const connector = key.slice(CONNECTOR_STATUS_PREFIX.length);
      if (connector.length === 0) return;
      if (valueBytes === null) {
        this.applyConnectorDeletion(connector);
        return;
      }
      const status = parseStatus(connector, undefined, this.deserializeValue(valueBytes));
      if (status !== null) this.applyConnectorStatus(status as ConnectConnectorStatus);
      return;
    }
    if (key.startsWith(TASK_STATUS_PREFIX)) {
      const id = parseTaskStatusKey(key);
      if (id === null) return;
      if (valueBytes === null) {
        this.applyTaskDeletion(id.connector, id.taskId);
        return;
      }
      const status = parseStatus(id.connector, id.taskId, this.deserializeValue(valueBytes));
      if (status !== null) this.applyTaskStatus(status as ConnectTaskStatus);
      return;
    }
    if (key.startsWith(TOPIC_STATUS_PREFIX)) {
      const id = parseTopicStatusKey(key);
      if (id === null) return;
      if (valueBytes === null) {
        this.applyTopicDeletion(id.connector, id.topic);
        return;
      }
      const value = this.deserializeValue(valueBytes);
      if (!isRecord(value) || !isRecord(value['topic'])) return;
      const inner = value['topic'];
      const status = parseTopicStatus({
        topic: inner['name'],
        connector: inner['connector'],
        task: inner['task'],
        discoverTimestamp: inner['discoverTimestamp'],
      });
      if (status !== null && status.topic === id.topic && status.connector === id.connector) {
        this.applyTopicStatus(status);
      }
    }
  }

  private applyConnectorStatus(status: ConnectConnectorStatus): void {
    const frozen = freezeStatus(status);
    this.connectorStatuses.set(frozen.connector, frozen);
    this.notify({ type: 'connector-status', status: frozen });
  }

  private applyTaskStatus(status: ConnectTaskStatus): void {
    const current = this.taskStatuses.get(taskStatusId(status.connector, status.taskId));
    if (isStaleUnassignedTaskStatus(current, status)) return;
    const frozen = freezeStatus(status) as ConnectTaskStatus;
    this.taskStatuses.set(taskStatusId(frozen.connector, frozen.taskId), frozen);
    this.notify({ type: 'task-status', status: frozen });
  }

  private applyTopicStatus(status: ConnectTopicStatus): void {
    const frozen = Object.freeze({ ...status });
    const topics = this.topicStatuses.get(frozen.connector) ?? new Map<string, ConnectTopicStatus>();
    topics.set(frozen.topic, frozen);
    this.topicStatuses.set(frozen.connector, topics);
    this.notify({ type: 'topic-status', status: frozen });
  }

  private applyConnectorDeletion(connector: string): void {
    this.connectorStatuses.delete(connector);
    for (const [key, status] of this.taskStatuses) {
      if (status.connector === connector) this.taskStatuses.delete(key);
    }
    this.topicStatuses.delete(connector);
    this.notify({ type: 'connector-deleted', connector });
  }

  private applyTaskDeletion(connector: string, taskId: number): void {
    this.taskStatuses.delete(taskStatusId(connector, taskId));
    this.notify({ type: 'task-deleted', connector, taskId });
  }

  private applyTopicDeletion(connector: string, topic: string): void {
    const topics = this.topicStatuses.get(connector);
    topics?.delete(topic);
    if (topics?.size === 0) this.topicStatuses.delete(connector);
    this.notify({ type: 'topic-deleted', connector, topic });
  }

  private async tombstoneConnectorStatuses(connector: string): Promise<void> {
    const messages: Array<{ readonly key: string; readonly value: null }> = [
      { key: connectorStatusKey(connector), value: null },
    ];
    for (const status of this.taskStatuses.values()) {
      if (status.connector === connector) messages.push({ key: taskStatusKey(connector, status.taskId), value: null });
    }
    for (const topic of this.topicStatuses.get(connector)?.keys() ?? []) {
      messages.push({ key: topicStatusKey(topic, connector), value: null });
    }
    try {
      await this.delivery.send(this.producer, { topic: this.topic, acks: -1, messages });
    } catch (error) {
      throw new ConnectDataError(`Could not write Kafka Connect status topic ${this.topic}`, { cause: error });
    }
    this.applyConnectorDeletion(connector);
  }

  private serializeStatus(status: ConnectConnectorStatus | ConnectTaskStatus): Buffer {
    return this.serializeValue({
      state: status.state,
      trace: status.trace ?? null,
      worker_id: status.workerId,
      generation: status.generation,
      version: status.version ?? null,
    });
  }

  private serializeValue(value: unknown): Buffer {
    const serialized = this.converter.fromConnectData(this.topic, null, value);
    if (serialized === null) throw new ConnectDataError('Kafka Connect status records must have values');
    return Buffer.from(serialized);
  }

  private deserializeValue(bytes: Buffer): unknown {
    return this.converter.toConnectData(this.topic, bytes).value;
  }

  private async send(key: string, value: Buffer | null): Promise<void> {
    try {
      await this.delivery.send(this.producer, {
        topic: this.topic,
        acks: -1,
        messages: [{ key, value }],
      });
    } catch (error) {
      throw new ConnectDataError(`Could not write Kafka Connect status topic ${this.topic}`, { cause: error });
    }
  }

  private notify(change: ConnectStatusChange): void {
    for (const listener of this.listeners) {
      try {
        listener(change);
      } catch {
        // Store listeners are independent; a listener error does not stop status log processing.
      }
    }
  }

  private assertOpen(): void {
    if (this.closed) throw new ConnectDataError('Kafka Connect status backing store is closed');
    if (this.failure !== undefined) {
      throw new ConnectDataError('Kafka Connect status backing store stopped after a consumer failure', { cause: this.failure });
    }
  }

  private closeResources(): Promise<void> {
    if (this.resourceCloseOperation !== undefined) return this.resourceCloseOperation;
    this.resourceCloseOperation = (async () => {
      const errors: unknown[] = [];
      await this.writes.run(async () => undefined).catch((error: unknown) => errors.push(error));
      this.removeCrashListener?.();
      this.removeCrashListener = undefined;
      if (this.consumerRunning) {
        await this.consumer.stop().catch((error: unknown) => errors.push(error));
        this.consumerRunning = false;
      }
      await this.runOperation?.catch((error: unknown) => errors.push(error));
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
      this.converter.close();
      if (errors.length > 0) throw new AggregateError(errors, 'Could not close Kafka Connect status backing store resources');
    })();
    return this.resourceCloseOperation;
  }
}

class AsyncMutex {
  private pending = Promise.resolve();

  run<T>(operation: () => Promise<T>): Promise<T> {
    const result = this.pending.then(operation);
    this.pending = result.then(() => undefined, () => undefined);
    return result;
  }
}

function validateOptions(options: KafkaJsConnectStatusBackingStoreOptions): void {
  const topic = options.topic ?? DEFAULT_STATUS_TOPIC;
  if (topic.trim().length === 0) throw new ConnectDataError('Kafka status topic must be a non-empty string');
  const timeout = options.snapshotTimeoutMs ?? DEFAULT_SNAPSHOT_TIMEOUT_MS;
  if (!Number.isSafeInteger(timeout) || timeout < 1 || timeout > MAX_TIMER_DELAY_MS) {
    throw new ConnectDataError(`Kafka status snapshot timeout must be between 1 and ${MAX_TIMER_DELAY_MS} ms`);
  }
  if (options.createTopic !== undefined) {
    const partitions = options.createTopic.partitions ?? DEFAULT_STATUS_PARTITIONS;
    const replicationFactor = options.createTopic.replicationFactor ?? DEFAULT_REPLICATION_FACTOR;
    if (!Number.isSafeInteger(partitions) || partitions < 1 || partitions > 32_767) {
      throw new ConnectDataError('Kafka status topic partitions must be a positive short integer');
    }
    if (!Number.isSafeInteger(replicationFactor) || replicationFactor < 1 || replicationFactor > 32_767) {
      throw new ConnectDataError('Kafka status topic replication factor must be a positive short integer');
    }
  }
}

function validateName(value: string, label: string): void {
  if (typeof value !== 'string' || value.trim().length === 0) throw new ConnectDataError(`${label} must be a non-empty string`);
}

function validateGeneration(generation: number): void {
  if (!Number.isSafeInteger(generation) || generation < 0 || generation > 2_147_483_647) {
    throw new ConnectDataError('Connect status generation must be a non-negative 32-bit integer');
  }
}

function validateStatusState(state: ConnectStatusState): void {
  if (!['UNASSIGNED', 'RUNNING', 'PAUSED', 'FAILED', 'DESTROYED', 'RESTARTING', 'STOPPED'].includes(state)) {
    throw new ConnectDataError(`Unsupported Connect status state ${String(state)}`);
  }
}

function validateConnectorStatus(status: ConnectConnectorStatus): void {
  validateName(status.connector, 'Connector name');
  validateStatusState(status.state);
  validateName(status.workerId, 'Connect status worker ID');
  validateGeneration(status.generation);
  if (status.trace !== undefined && typeof status.trace !== 'string') throw new ConnectDataError('Connect status trace must be a string');
  if (status.version !== undefined && typeof status.version !== 'string') throw new ConnectDataError('Connect status version must be a string');
}

function validateTaskStatus(status: ConnectTaskStatus): void {
  validateConnectorStatus(status);
  validateTaskId(status.taskId);
}

function validateTaskId(taskId: number): void {
  if (!Number.isSafeInteger(taskId) || taskId < 0) throw new ConnectDataError('Connect task ID must be a non-negative integer');
}

function validateTopicStatus(status: ConnectTopicStatus): void {
  validateName(status.connector, 'Connector name');
  validateName(status.topic, 'Topic name');
  validateTaskId(status.task);
  if (!Number.isSafeInteger(status.discoverTimestamp) || status.discoverTimestamp < 0) {
    throw new ConnectDataError('Connect topic discovery timestamp must be a non-negative safe integer');
  }
}

function connectorStatusKey(connector: string): string {
  return `${CONNECTOR_STATUS_PREFIX}${connector}`;
}

function taskStatusKey(connector: string, taskId: number): string {
  return `${TASK_STATUS_PREFIX}${connector}-${taskId}`;
}

function topicStatusKey(topic: string, connector: string): string {
  return `${TOPIC_STATUS_PREFIX}${topic}${TOPIC_STATUS_SEPARATOR}${connector}`;
}

function taskStatusId(connector: string, taskId: number): string {
  return `${connector}\u0000${taskId}`;
}

function parseTaskStatusKey(key: string): { readonly connector: string; readonly taskId: number } | null {
  const match = /^status-task-(.+)-(\d+)$/.exec(key);
  if (match === null) return null;
  const taskId = Number(match[2]);
  return Number.isSafeInteger(taskId) ? { connector: match[1]!, taskId } : null;
}

function parseTopicStatusKey(key: string): { readonly topic: string; readonly connector: string } | null {
  const separator = key.indexOf(TOPIC_STATUS_SEPARATOR, TOPIC_STATUS_PREFIX.length);
  if (separator < 0) return null;
  const topic = key.slice(TOPIC_STATUS_PREFIX.length, separator);
  const connector = key.slice(separator + TOPIC_STATUS_SEPARATOR.length);
  return topic.length > 0 && connector.length > 0 ? { topic, connector } : null;
}

function parseStatus(
  connector: string,
  taskId: number | undefined,
  value: unknown,
): ConnectConnectorStatus | ConnectTaskStatus | null {
  if (!isRecord(value)) return null;
  const state = value['state'];
  const workerId = value['worker_id'];
  const generation = connectJsonInteger(value['generation']);
  if (typeof state !== 'string' || !['UNASSIGNED', 'RUNNING', 'PAUSED', 'FAILED', 'DESTROYED', 'RESTARTING', 'STOPPED'].includes(state) ||
    typeof workerId !== 'string' || generation === null) {
    return null;
  }
  const trace = value['trace'];
  const version = value['version'];
  if ((trace !== null && trace !== undefined && typeof trace !== 'string') ||
    (version !== null && version !== undefined && typeof version !== 'string')) return null;
  const base = {
    connector,
    state: state as ConnectStatusState,
    workerId,
    generation,
    ...(typeof trace === 'string' ? { trace } : {}),
    ...(typeof version === 'string' ? { version } : {}),
  };
  return taskId === undefined ? Object.freeze(base) : Object.freeze({ ...base, taskId });
}

function parseTopicStatus(value: unknown): ConnectTopicStatus | null {
  if (!isRecord(value) || typeof value['topic'] !== 'string' || typeof value['connector'] !== 'string') return null;
  const task = connectJsonInteger(value['task']);
  const discoverTimestamp = connectJsonInteger(value['discoverTimestamp']);
  if (task === null || discoverTimestamp === null) return null;
  return Object.freeze({
    topic: value['topic'],
    connector: value['connector'],
    task,
    discoverTimestamp,
  });
}

function freezeStatus<T extends ConnectConnectorStatus | ConnectTaskStatus>(status: T): T {
  return Object.freeze({ ...status }) as unknown as T;
}

function canReplaceStatus(
  current: ConnectConnectorStatus | undefined,
  next: ConnectConnectorStatus,
): boolean {
  return current === undefined || current.workerId === next.workerId || current.generation <= next.generation;
}

function isStaleUnassignedTaskStatus(
  current: ConnectTaskStatus | undefined,
  next: ConnectTaskStatus,
): boolean {
  return next.state === 'UNASSIGNED' && current?.state === 'RUNNING' && current.generation >= next.generation;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value) || value instanceof Uint8Array) return false;
  const prototype = Object.getPrototypeOf(value) as unknown;
  return prototype === Object.prototype || prototype === null;
}

async function waitForSnapshot(snapshotReady: Promise<void>, timeoutMs: number, topic: string): Promise<void> {
  let timer: NodeJS.Timeout;
  const timeout = new Promise<never>((_resolve, reject) => {
    timer = setTimeout(() => reject(new ConnectDataError(`Timed out reading Kafka status topic ${topic}`)), timeoutMs);
  });
  try {
    await Promise.race([snapshotReady, timeout]);
  } finally {
    clearTimeout(timer!);
  }
}
