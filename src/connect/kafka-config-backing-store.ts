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
import { connectJsonInteger, JsonConverter } from './converter.js';
import type { ConnectorConfig } from './connector.js';

export type ConnectTargetState = 'PAUSED' | 'STARTED' | 'STOPPED';

export interface KafkaConnectTopicCreationOptions {
  readonly replicationFactor?: number;
}

export interface KafkaJsConnectConfigBackingStoreOptions {
  readonly kafka: KafkaConfig;
  readonly topic?: string;
  readonly consumerConfig?: Omit<ConsumerConfig, 'groupId'>;
  readonly producerConfig?: ProducerConfig;
  /** Creates the single-partition compacted topic when it is absent. */
  readonly createTopic?: KafkaConnectTopicCreationOptions;
  readonly snapshotTimeoutMs?: number;
}

export interface StoredConnectorConfig {
  readonly name: string;
  readonly config: ConnectorConfig;
  readonly targetState: ConnectTargetState;
  readonly taskConfigs: readonly ConnectorConfig[];
}

export type ConnectConfigChange =
  | { readonly type: 'connector-updated'; readonly connector: StoredConnectorConfig }
  | { readonly type: 'connector-deleted'; readonly name: string }
  | { readonly type: 'tasks-updated'; readonly name: string; readonly taskConfigs: readonly ConnectorConfig[] }
  | { readonly type: 'task-reconfiguration-requested'; readonly name: string; readonly requestId: string };

const CONNECTOR_PREFIX = 'connector-';
const TARGET_STATE_PREFIX = 'target-state-';
const TASK_PREFIX = 'task-';
const COMMIT_TASKS_PREFIX = 'commit-';
const RECONFIGURATION_REQUEST_PREFIX = 'reconfigure-request-';
const RECONFIGURATION_ACK_PREFIX = 'reconfigure-ack-';
const INTERNAL_BARRIER_PREFIX = '\u0000debezium-typescript-load-barrier-';
const DEFAULT_CONFIG_TOPIC = 'connect-configs';
const MAX_TIMER_DELAY_MS = 2_147_483_647;

/** Kafka Connect 4.4 config topic storage for connector configs, task configs, and target states. */
export class KafkaJsConnectConfigBackingStore {
  private readonly kafka: Kafka;
  private readonly topic: string;
  private readonly createTopic: KafkaConnectTopicCreationOptions | undefined;
  private readonly snapshotTimeoutMs: number;
  private readonly converter = new JsonConverter({ schemasEnable: false });
  private readonly admin: Admin;
  private readonly producer: Producer;
  private readonly consumer: Consumer;
  private readonly connectors = new Map<string, ConnectorConfig>();
  private readonly targetStates = new Map<string, ConnectTargetState>();
  private readonly taskConfigs = new Map<string, readonly ConnectorConfig[]>();
  private readonly pendingTaskConfigs = new Map<string, Map<number, ConnectorConfig>>();
  private readonly inconsistentTaskConfigs = new Set<string>();
  private readonly taskReconfigurationRequests = new Map<string, string>();
  private readonly taskReconfigurationAcknowledgements = new Map<string, string>();
  private readonly listeners = new Set<(change: ConnectConfigChange) => void>();
  private readonly writes = new AsyncMutex();
  private position = 0n;
  private pendingRead: { readonly end: bigint; resolve(): void; reject(error: unknown): void } | undefined;
  private adminConnected = false;
  private producerConnected = false;
  private consumerConnected = false;
  private consumerRunning = false;
  private barrierKey: string | undefined;
  private barrierId: string | undefined;
  private resolveBarrier: (() => void) | undefined;
  private rejectBarrier: ((error: unknown) => void) | undefined;
  private removeCrashListener: (() => void) | undefined;
  private runOperation: Promise<void> | null = null;
  private closeOperation: Promise<void> | null = null;
  private resourceCloseOperation: Promise<void> | null = null;
  private failure: unknown;
  private failed = false;
  private closed = false;

  private constructor(options: KafkaJsConnectConfigBackingStoreOptions) {
    validateOptions(options);
    this.kafka = new Kafka(options.kafka);
    this.topic = options.topic ?? DEFAULT_CONFIG_TOPIC;
    this.createTopic = options.createTopic;
    this.snapshotTimeoutMs = options.snapshotTimeoutMs ?? 30_000;
    this.admin = this.kafka.admin();
    this.producer = this.kafka.producer(options.producerConfig);
    this.consumer = this.kafka.consumer({
      ...options.consumerConfig,
      groupId: `dbzts-config-reader-${randomUUID()}`,
    });
  }

  static async open(options: KafkaJsConnectConfigBackingStoreOptions): Promise<KafkaJsConnectConfigBackingStore> {
    const store = new KafkaJsConnectConfigBackingStore(options);
    try {
      await store.initialize();
      return store;
    } catch (error) {
      const closeError = await store.close().then(() => undefined, (failure: unknown) => failure);
      if (closeError !== undefined) {
        throw new AggregateError([error, closeError], 'Could not open Kafka Connect config backing store');
      }
      throw error;
    }
  }

  get topicName(): string {
    return this.topic;
  }

  listConnectors(): readonly string[] {
    this.assertOpen();
    return Object.freeze([...this.connectors.keys()].sort());
  }

  getConnector(name: string): StoredConnectorConfig | null {
    this.assertOpen();
    const config = this.connectors.get(name);
    if (config === undefined) return null;
    return Object.freeze({
      name,
      config: freezeConfig(config),
      targetState: this.targetStates.get(name) ?? 'STARTED',
      taskConfigs: Object.freeze((this.taskConfigs.get(name) ?? []).map(freezeConfig)),
    });
  }

  getConnectorTaskConfigs(name: string): readonly ConnectorConfig[] | null {
    this.assertOpen();
    const configs = this.taskConfigs.get(name);
    return configs === undefined ? null : Object.freeze(configs.map(freezeConfig));
  }

  hasInconsistentTaskConfigs(name: string): boolean {
    this.assertOpen();
    return this.inconsistentTaskConfigs.has(name);
  }

  getPendingTaskReconfiguration(name: string): string | null {
    this.assertOpen();
    const requestId = this.taskReconfigurationRequests.get(name);
    return requestId === undefined || requestId === this.taskReconfigurationAcknowledgements.get(name) ? null : requestId;
  }

  async requestTaskReconfiguration(name: string): Promise<string> {
    validateConnectorName(name);
    this.assertOpen();
    const requestId = randomUUID();
    await this.writes.run(async () => {
      if (!this.connectors.has(name)) throw new ConnectDataError(`Connector ${name} does not exist in the config backing store`);
      const value = this.serializeValue({ request_id: requestId });
      await this.send([{ key: `${RECONFIGURATION_REQUEST_PREFIX}${name}`, value }]);
    });
    return requestId;
  }

  async acknowledgeTaskReconfiguration(name: string, requestId: string): Promise<void> {
    validateConnectorName(name);
    if (typeof requestId !== 'string' || requestId.trim().length === 0) {
      throw new ConnectDataError('Task reconfiguration request ID must be a non-empty string');
    }
    this.assertOpen();
    await this.writes.run(async () => {
      if (this.taskReconfigurationRequests.get(name) !== requestId) return;
      const value = this.serializeValue({ request_id: requestId });
      await this.send([{ key: `${RECONFIGURATION_ACK_PREFIX}${name}`, value }]);
    });
  }

  subscribe(listener: (change: ConnectConfigChange) => void): () => void {
    this.assertOpen();
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  }

  async putConnectorConfig(
    name: string,
    config: ConnectorConfig,
    targetState?: ConnectTargetState,
  ): Promise<void> {
    validateConnectorName(name);
    validateConfig(config);
    this.assertOpen();
    await this.writes.run(async () => {
      const messages: Array<{ key: string; value: Buffer }> = [];
      if (targetState !== undefined) messages.push({ key: targetStateKey(name), value: this.serializeTargetState(targetState) });
      messages.push({ key: connectorKey(name), value: this.serializeProperties(config) });
      await this.send(messages);
    });
  }

  async updateTargetState(name: string, targetState: ConnectTargetState): Promise<void> {
    validateConnectorName(name);
    this.assertOpen();
    await this.writes.run(async () => {
      await this.send([{ key: targetStateKey(name), value: this.serializeTargetState(targetState) }]);
    });
  }

  async removeConnectorConfig(name: string): Promise<void> {
    validateConnectorName(name);
    this.assertOpen();
    await this.writes.run(async () => {
      await this.send([
        { key: connectorKey(name), value: null },
        { key: targetStateKey(name), value: null },
        { key: `${RECONFIGURATION_REQUEST_PREFIX}${name}`, value: null },
        { key: `${RECONFIGURATION_ACK_PREFIX}${name}`, value: null },
      ]);
    });
  }

  async putTaskConfigs(name: string, configs: readonly ConnectorConfig[]): Promise<void> {
    validateConnectorName(name);
    if (!Array.isArray(configs)) throw new ConnectDataError('Task configurations must be an array');
    for (const config of configs) validateConfig(config);
    this.assertOpen();
    await this.writes.run(async () => {
      const messages = configs.map((config, id) => ({
        key: taskKey(name, id),
        value: this.serializeProperties(config),
      }));
      if (messages.length > 0) await this.send(messages);
      const taskCount = this.serializeValue({ tasks: configs.length });
      await this.send([{ key: `${COMMIT_TASKS_PREFIX}${name}`, value: taskCount }]);
    });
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

  private async initialize(): Promise<void> {
    await this.admin.connect();
    this.adminConnected = true;
    const topics = await this.admin.listTopics();
    if (!topics.includes(this.topic)) {
      if (this.createTopic === undefined) throw new ConnectDataError(`Kafka config topic ${this.topic} does not exist`);
      await this.admin.createTopics({
        waitForLeaders: true,
        topics: [{
          topic: this.topic,
          numPartitions: 1,
          replicationFactor: this.createTopic.replicationFactor ?? 3,
          configEntries: [{ name: 'cleanup.policy', value: 'compact' }],
        }],
      });
    }
    const partitions = await fetchTopicOffsets(this.admin, this.topic);
    if (partitions.length !== 1 || partitions[0]?.partition !== 0) {
      throw new ConnectDataError(`Kafka config topic ${this.topic} must have exactly one partition`);
    }

    await this.producer.connect();
    this.producerConnected = true;
    await this.consumer.connect();
    this.consumerConnected = true;
    await this.consumer.subscribe({ topic: this.topic, fromBeginning: true });

    const barrierId = randomUUID();
    const barrierKey = `${TARGET_STATE_PREFIX}${INTERNAL_BARRIER_PREFIX}${barrierId}`;
    this.barrierKey = barrierKey;
    this.barrierId = barrierId;
    const snapshotReady = new Promise<void>((resolve, reject) => {
      this.resolveBarrier = resolve;
      this.rejectBarrier = reject;
    });
    void snapshotReady.catch(() => undefined);
    this.removeCrashListener = this.consumer.on(this.consumer.events.CRASH, ({ payload }) => {
      if (!payload.restart) this.fail(payload.error);
    });

    this.consumerRunning = true;
    this.runOperation = this.consumer.run({
      autoCommit: true,
      partitionsConsumedConcurrently: 1,
      eachMessage: async ({ message }) => {
        const offset = BigInt(message.offset);
        // A restarted consumer reads again what it had not committed yet.
        if (offset < this.position) return;
        try {
          this.readConfigRecord(message.key, message.value);
        } catch (error) {
          // As in Kafka Connect, a record that cannot be parsed must not keep every worker from starting.
          if (!(error instanceof ConnectDataError)) throw error;
        }
        this.position = offset + 1n;
        if (this.pendingRead !== undefined && this.position >= this.pendingRead.end) this.pendingRead.resolve();
      },
    });
    void this.runOperation.catch((error: unknown) => this.fail(error));

    const barrierValue = this.serializeTargetState('PAUSED');
    await this.send([{ key: barrierKey, value: barrierValue }]);
    await waitForBarrier(snapshotReady, this.snapshotTimeoutMs, this.topic);
    this.resolveBarrier = undefined;
    this.rejectBarrier = undefined;
    await this.send([{ key: barrierKey, value: null }]);
  }

  private readConfigRecord(keyBytes: Buffer | null, valueBytes: Buffer | null): void {
    if (keyBytes === null) return;
    const key = keyBytes.toString('utf8');
    if (key === this.barrierKey) {
      if (valueBytes === null) return;
      const value = this.converter.toConnectData(this.topic, valueBytes).value;
      if (isRecord(value) && value['state'] === 'PAUSED' && this.barrierId !== undefined) {
        this.resolveBarrier?.();
      }
      return;
    }
    if (key.startsWith(`${TARGET_STATE_PREFIX}${INTERNAL_BARRIER_PREFIX}`)) return;

    if (key.startsWith(CONNECTOR_PREFIX)) {
      const name = key.slice(CONNECTOR_PREFIX.length);
      if (name.length === 0) return;
      if (valueBytes === null) this.applyConnectorDeletion(name);
      else this.applyConnectorRecord(name, parseProperties(this.topic, this.converter.toConnectData(this.topic, valueBytes).value));
      return;
    }
    if (key.startsWith(TARGET_STATE_PREFIX)) {
      const name = key.slice(TARGET_STATE_PREFIX.length);
      if (name.length === 0) return;
      if (valueBytes === null) {
        this.targetStates.delete(name);
        this.notifyConnector(name);
      } else {
        const value = this.converter.toConnectData(this.topic, valueBytes).value;
        const state = parseTargetState(value);
        this.applyTargetStateRecord(name, state);
      }
      return;
    }
    if (key.startsWith(RECONFIGURATION_REQUEST_PREFIX)) {
      const name = key.slice(RECONFIGURATION_REQUEST_PREFIX.length);
      if (name.length === 0) return;
      if (valueBytes === null) {
        this.taskReconfigurationRequests.delete(name);
        return;
      }
      const value = this.converter.toConnectData(this.topic, valueBytes).value;
      if (isRecord(value) && typeof value['request_id'] === 'string' && value['request_id'].length > 0) {
        this.applyTaskReconfigurationRequest(name, value['request_id']);
      }
      return;
    }
    if (key.startsWith(RECONFIGURATION_ACK_PREFIX)) {
      const name = key.slice(RECONFIGURATION_ACK_PREFIX.length);
      if (name.length === 0) return;
      if (valueBytes === null) {
        this.taskReconfigurationAcknowledgements.delete(name);
        return;
      }
      const value = this.converter.toConnectData(this.topic, valueBytes).value;
      if (isRecord(value) && typeof value['request_id'] === 'string' && value['request_id'].length > 0) {
        this.taskReconfigurationAcknowledgements.set(name, value['request_id']);
      }
      return;
    }
    if (key.startsWith(TASK_PREFIX)) {
      const taskKeyValue = parseTaskKey(key);
      if (taskKeyValue === null) return;
      if (valueBytes === null) {
        this.pendingTaskConfigs.get(taskKeyValue.name)?.delete(taskKeyValue.id);
      } else {
        const config = parseProperties(this.topic, this.converter.toConnectData(this.topic, valueBytes).value);
        const pending = this.pendingTaskConfigs.get(taskKeyValue.name) ?? new Map<number, ConnectorConfig>();
        pending.set(taskKeyValue.id, config);
        this.pendingTaskConfigs.set(taskKeyValue.name, pending);
      }
      return;
    }
    if (key.startsWith(COMMIT_TASKS_PREFIX)) {
      const name = key.slice(COMMIT_TASKS_PREFIX.length);
      if (name.length === 0 || valueBytes === null) return;
      const value = this.converter.toConnectData(this.topic, valueBytes).value;
      const taskCount = isRecord(value) ? connectJsonInteger(value['tasks']) : null;
      if (taskCount !== null) this.applyTaskCommit(name, taskCount);
    }
  }

  private applyConnectorRecord(name: string, config: ConnectorConfig): void {
    this.connectors.set(name, freezeConfig(config));
    this.notifyConnector(name);
  }

  private applyConnectorDeletion(name: string): void {
    this.connectors.delete(name);
    this.targetStates.delete(name);
    this.taskConfigs.delete(name);
    this.pendingTaskConfigs.delete(name);
    this.inconsistentTaskConfigs.delete(name);
    this.taskReconfigurationRequests.delete(name);
    this.taskReconfigurationAcknowledgements.delete(name);
    this.notify({ type: 'connector-deleted', name });
  }

  private applyTargetStateRecord(name: string, state: ConnectTargetState): void {
    this.targetStates.set(name, state);
    this.notifyConnector(name);
  }

  private applyTaskReconfigurationRequest(name: string, requestId: string): void {
    this.taskReconfigurationRequests.set(name, requestId);
    this.notify({ type: 'task-reconfiguration-requested', name, requestId });
  }

  private applyTaskCommit(name: string, taskCount: number): void {
    const pending = this.pendingTaskConfigs.get(name) ?? new Map<number, ConnectorConfig>();
    const configs: ConnectorConfig[] = [];
    for (let id = 0; id < taskCount; id++) {
      const config = pending.get(id);
      if (config === undefined) {
        this.inconsistentTaskConfigs.add(name);
        return;
      }
      configs.push(config);
    }
    this.inconsistentTaskConfigs.delete(name);
    const frozen = Object.freeze(configs.map(freezeConfig));
    this.taskConfigs.set(name, frozen);
    this.notify({ type: 'tasks-updated', name, taskConfigs: frozen });
  }

  private notifyConnector(name: string): void {
    const connector = this.getConnectorWithoutCheck(name);
    if (connector !== null) this.notify({ type: 'connector-updated', connector });
  }

  private getConnectorWithoutCheck(name: string): StoredConnectorConfig | null {
    const config = this.connectors.get(name);
    if (config === undefined) return null;
    return Object.freeze({
      name,
      config: freezeConfig(config),
      targetState: this.targetStates.get(name) ?? 'STARTED',
      taskConfigs: Object.freeze((this.taskConfigs.get(name) ?? []).map(freezeConfig)),
    });
  }

  private notify(change: ConnectConfigChange): void {
    for (const listener of this.listeners) {
      try {
        listener(change);
      } catch {
        // Store listeners are independent; a listener error does not stop config log processing.
      }
    }
  }

  private serializeProperties(config: ConnectorConfig): Buffer {
    return this.serializeValue({ properties: config });
  }

  private serializeTargetState(state: ConnectTargetState): Buffer {
    const legacyState = state === 'STOPPED' ? 'PAUSED' : state;
    return this.serializeValue({ state: legacyState, 'state.v2': state });
  }

  private serializeValue(value: unknown): Buffer {
    const serialized = this.converter.fromConnectData(this.topic, null, value);
    if (serialized === null) throw new ConnectDataError('Kafka Connect config records must have values');
    return Buffer.from(serialized);
  }

  /** Writes records and waits until this store has read them, so state only ever changes in log order. */
  private async send(messages: readonly { readonly key: string; readonly value: Buffer | null }[]): Promise<void> {
    let baseOffset: string | undefined;
    try {
      const [metadata] = await this.producer.send({
        topic: this.topic,
        acks: -1,
        messages: messages.map(({ key, value }) => ({ key, value })),
      });
      baseOffset = metadata?.baseOffset;
    } catch (error) {
      throw new ConnectDataError(`Could not write Kafka Connect config topic ${this.topic}`, { cause: error });
    }
    if (baseOffset === undefined) throw new ConnectDataError(`Kafka returned no offset for config topic ${this.topic}`);
    const end = BigInt(baseOffset) + BigInt(messages.length);
    if (this.position >= end) return;
    if (this.failed) throw this.failure;
    const read = new Promise<void>((resolve, reject) => { this.pendingRead = { end, resolve, reject }; });
    try {
      await waitForBarrier(read, this.snapshotTimeoutMs, this.topic);
    } finally {
      this.pendingRead = undefined;
    }
  }

  private fail(error: unknown): void {
    this.failure = error;
    this.failed = true;
    this.rejectBarrier?.(error);
    this.pendingRead?.reject(error);
  }

  private assertOpen(): void {
    if (this.closed) throw new ConnectDataError('Kafka Connect config backing store is closed');
    if (this.failed) throw new ConnectDataError('Kafka Connect config backing store stopped after a consumer failure', { cause: this.failure });
  }

  private closeResources(): Promise<void> {
    if (this.resourceCloseOperation !== null) return this.resourceCloseOperation;
    this.resourceCloseOperation = (async () => {
      const errors: unknown[] = [];
      await this.writes.run(async () => undefined).catch((error: unknown) => errors.push(error));
      this.removeCrashListener?.();
      this.removeCrashListener = undefined;
      if (this.consumerRunning) {
        await this.consumer.stop().catch((error: unknown) => errors.push(error));
        this.consumerRunning = false;
      }
      if (this.runOperation !== null) await this.runOperation.catch((error: unknown) => errors.push(error));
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
      if (errors.length > 0) throw new AggregateError(errors, 'Could not close Kafka Connect config backing store resources');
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

function validateOptions(options: KafkaJsConnectConfigBackingStoreOptions): void {
  const topic = options.topic ?? DEFAULT_CONFIG_TOPIC;
  if (topic.trim().length === 0) throw new ConnectDataError('Kafka Connect config topic must be a non-empty string');
  const timeout = options.snapshotTimeoutMs ?? 30_000;
  if (!Number.isSafeInteger(timeout) || timeout < 1 || timeout > MAX_TIMER_DELAY_MS) {
    throw new ConnectDataError(`Kafka config snapshot timeout must be between 1 and ${MAX_TIMER_DELAY_MS} ms`);
  }
  if (options.createTopic !== undefined) {
    const replicationFactor = options.createTopic.replicationFactor ?? 3;
    if (!Number.isSafeInteger(replicationFactor) || replicationFactor < 1 || replicationFactor > 32_767) {
      throw new ConnectDataError('Kafka config topic replication factor must be a positive short integer');
    }
  }
}

function validateConnectorName(name: string): void {
  if (typeof name !== 'string' || name.trim().length === 0) throw new ConnectDataError('Connector name must be a non-empty string');
  if (name.startsWith(INTERNAL_BARRIER_PREFIX)) throw new ConnectDataError('Connector name uses a reserved internal prefix');
}

function validateConfig(config: ConnectorConfig): void {
  if (typeof config !== 'object' || config === null || Array.isArray(config)) {
    throw new ConnectDataError('Connector config must be an object');
  }
  for (const [key, value] of Object.entries(config)) {
    if (typeof key !== 'string' || key.length === 0 || typeof value !== 'string') {
      throw new ConnectDataError('Connector config values must be strings with non-empty names');
    }
  }
}

function connectorKey(name: string): string {
  return `${CONNECTOR_PREFIX}${name}`;
}

function targetStateKey(name: string): string {
  return `${TARGET_STATE_PREFIX}${name}`;
}

function taskKey(name: string, id: number): string {
  return `${TASK_PREFIX}${name}-${id}`;
}

function parseTaskKey(key: string): { readonly name: string; readonly id: number } | null {
  const match = /^task-(.+)-(\d+)$/.exec(key);
  if (match === null) return null;
  const name = match[1]!;
  const id = Number(match[2]);
  return name.length > 0 && Number.isSafeInteger(id) ? { name, id } : null;
}

function parseProperties(topic: string, value: unknown): ConnectorConfig {
  if (!isRecord(value) || !isRecord(value['properties'])) {
    throw new ConnectDataError(`Kafka config topic ${topic} contains a record without a properties object`);
  }
  const config = value['properties'];
  if (Object.values(config).some((member) => member !== null && typeof member !== 'string')) {
    throw new ConnectDataError(`Kafka config topic ${topic} contains a non-string connector property`);
  }
  const normalized: Record<string, string> = {};
  for (const [key, member] of Object.entries(config)) {
    if (typeof member === 'string') normalized[key] = member;
  }
  return freezeConfig(normalized);
}

function parseTargetState(value: unknown): ConnectTargetState {
  if (!isRecord(value)) throw new ConnectDataError('Kafka config target state must be an object');
  const state = value['state.v2'] ?? value['state'];
  if (state !== 'PAUSED' && state !== 'STARTED' && state !== 'STOPPED') {
    throw new ConnectDataError('Kafka config topic contains an invalid target state');
  }
  return state;
}

function freezeConfig(config: ConnectorConfig): ConnectorConfig {
  return Object.freeze({ ...config });
}

function isRecord(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value) || value instanceof Uint8Array) return false;
  const prototype = Object.getPrototypeOf(value) as unknown;
  return prototype === Object.prototype || prototype === null;
}

async function waitForBarrier(snapshotReady: Promise<void>, timeoutMs: number, topic: string): Promise<void> {
  let timer: NodeJS.Timeout;
  const timeout = new Promise<never>((_resolve, reject) => {
    timer = setTimeout(() => reject(new ConnectDataError(`Timed out reading Kafka config topic ${topic}`)), timeoutMs);
  });
  try {
    await Promise.race([snapshotReady, timeout]);
  } finally {
    clearTimeout(timer!);
  }
}
