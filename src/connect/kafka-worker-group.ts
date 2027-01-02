/// <reference lib="esnext.disposable" preserve="true" />
import {
  Kafka,
  type Consumer,
  type ConsumerConfig,
  type KafkaConfig,
} from 'kafkajs';
import { ConnectDataError } from './data.js';
import { fetchTopicOffsets } from './kafka-topic.js';

const DEFAULT_ASSIGNMENT_TOPIC = 'debezium-connect-worker-assignments';
const DEFAULT_PARTITIONS = 256;
const DEFAULT_REPLICATION_FACTOR = 3;
const DEFAULT_JOIN_TIMEOUT_MS = 30_000;
const MAX_TIMER_DELAY_MS = 2_147_483_647;

export interface ConnectWorkerGroupTopicOptions {
  readonly partitions?: number;
  readonly replicationFactor?: number;
}

export interface KafkaJsConnectWorkerGroupOptions {
  readonly kafka: KafkaConfig;
  /** Kafka consumer group shared by all workers that manage the same Connect cluster. */
  readonly groupId: string;
  /** A partitioned topic used to map connector and task identities to worker owners. */
  readonly assignmentTopic?: string;
  readonly consumerConfig?: Omit<ConsumerConfig, 'groupId'>;
  /** Creates the assignment topic when it does not exist. */
  readonly createTopic?: ConnectWorkerGroupTopicOptions;
  readonly joinTimeoutMs?: number;
}

export interface ConnectWorkerGroupAssignment {
  readonly groupId: string;
  readonly topic: string;
  readonly ready: boolean;
  readonly memberId?: string;
  readonly leaderId?: string;
  readonly isLeader?: boolean;
  readonly generation?: number;
  readonly partitions: readonly number[];
}

/** Kafka-backed membership and deterministic virtual-partition ownership for Connect workers. */
export class KafkaJsConnectWorkerGroup {
  private readonly kafka: Kafka;
  private readonly groupId: string;
  private readonly topic: string;
  private readonly consumerConfig: Omit<ConsumerConfig, 'groupId'> | undefined;
  private readonly createTopic: ConnectWorkerGroupTopicOptions | undefined;
  private readonly joinTimeoutMs: number;
  private readonly admin;
  private readonly consumer: Consumer;
  private readonly listeners = new Set<(assignment: ConnectWorkerGroupAssignment) => void>();
  private readonly lifecycle = new AsyncMutex();
  private assignment: ConnectWorkerGroupAssignment;
  private partitionCount = 0;
  private lastGeneration: number | undefined;
  private adminConnected = false;
  private consumerConnected = false;
  private consumerRunning = false;
  private clusterIdPromise: Promise<string> | undefined;
  private removeGroupJoin: (() => void) | undefined;
  private removeHeartbeatListener: (() => void) | undefined;
  private removeRebalancing: (() => void) | undefined;
  private removeCrashListener: (() => void) | undefined;
  private initialJoin: Deferred | undefined;
  private runOperation: Promise<void> | undefined;
  private closeOperation: Promise<void> | undefined;
  private failure: unknown;
  private closed = false;

  private constructor(options: KafkaJsConnectWorkerGroupOptions) {
    validateOptions(options);
    this.kafka = new Kafka(options.kafka);
    this.groupId = options.groupId;
    this.topic = options.assignmentTopic ?? DEFAULT_ASSIGNMENT_TOPIC;
    this.consumerConfig = options.consumerConfig;
    this.createTopic = options.createTopic;
    this.joinTimeoutMs = options.joinTimeoutMs ?? DEFAULT_JOIN_TIMEOUT_MS;
    this.admin = this.kafka.admin();
    this.consumer = this.kafka.consumer({
      ...this.consumerConfig,
      groupId: this.groupId,
    });
    this.assignment = Object.freeze({
      groupId: this.groupId,
      topic: this.topic,
      ready: false,
      partitions: Object.freeze([]),
    });
  }

  static async open(options: KafkaJsConnectWorkerGroupOptions): Promise<KafkaJsConnectWorkerGroup> {
    const group = new KafkaJsConnectWorkerGroup(options);
    try {
      await group.initialize();
      return group;
    } catch (error) {
      await group.close().catch(() => undefined);
      throw error;
    }
  }

  get assignmentTopic(): string {
    return this.topic;
  }

  get currentAssignment(): ConnectWorkerGroupAssignment {
    return this.assignment;
  }

  get virtualPartitionCount(): number {
    return this.partitionCount;
  }

  getKafkaClusterId(): Promise<string> {
    this.assertOpen();
    if (this.clusterIdPromise === undefined) {
      this.clusterIdPromise = this.admin.describeCluster().then(({ clusterId }) => clusterId).catch((error: unknown) => {
        this.clusterIdPromise = undefined;
        throw error;
      });
    }
    return this.clusterIdPromise;
  }

  /** Returns the virtual partition used by a connector or task identity. */
  partitionFor(identity: string): number {
    if (typeof identity !== 'string' || identity.length === 0) {
      throw new ConnectDataError('Worker assignment identity must be a non-empty string');
    }
    if (this.partitionCount < 1) throw new ConnectDataError('Connect worker group has not joined its Kafka group');
    return stableHash(identity) % this.partitionCount;
  }

  /** Returns true while this worker owns the virtual partition for an identity. */
  owns(identity: string): boolean {
    if (!this.assignment.ready) return false;
    return this.assignment.partitions.includes(this.partitionFor(identity));
  }

  subscribe(listener: (assignment: ConnectWorkerGroupAssignment) => void): () => void {
    this.assertOpen();
    this.listeners.add(listener);
    listener(this.assignment);
    return () => this.listeners.delete(listener);
  }

  /** Forces the group to refresh assignments after connector or task configs change. */
  requestRebalance(): Promise<void> {
    return this.lifecycle.run(async () => {
      this.assertOpen();
      if (!this.consumerRunning) throw new ConnectDataError('Connect worker group consumer is not running');
      const nextJoin = createDeferred();
      this.initialJoin = nextJoin;
      this.setAssignment({
        groupId: this.groupId,
        topic: this.topic,
        ready: false,
        ...(this.assignment.generation === undefined ? {} : { generation: this.assignment.generation }),
        partitions: Object.freeze([]),
      });
      await this.consumer.stop();
      this.consumerRunning = false;
      await this.runOperation?.catch(() => undefined);
      await this.startConsumer();
      await waitForJoin(nextJoin.promise, this.joinTimeoutMs, this.groupId);
    });
  }

  close(): Promise<void> {
    if (this.closeOperation !== undefined) return this.closeOperation;
    this.closed = true;
    this.closeOperation = this.closeOnce();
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
      if (this.createTopic === undefined) {
        throw new ConnectDataError(`Kafka worker assignment topic ${this.topic} does not exist`);
      }
      await this.admin.createTopics({
        waitForLeaders: true,
        topics: [{
          topic: this.topic,
          numPartitions: this.createTopic.partitions ?? DEFAULT_PARTITIONS,
          replicationFactor: this.createTopic.replicationFactor ?? DEFAULT_REPLICATION_FACTOR,
          configEntries: [{ name: 'cleanup.policy', value: 'compact' }],
        }],
      });
    }
    const partitions = await fetchTopicOffsets(this.admin, this.topic);
    if (partitions.length < 1 || partitions.some((entry, index) => entry.partition !== index)) {
      throw new ConnectDataError(`Kafka worker assignment topic ${this.topic} must have contiguous partitions starting at 0`);
    }
    this.partitionCount = partitions.length;

    await this.consumer.connect();
    this.consumerConnected = true;
    await this.consumer.subscribe({ topic: this.topic, fromBeginning: false });
    this.attachConsumerListeners();
    const initialJoin = createDeferred();
    this.initialJoin = initialJoin;
    await this.startConsumer();
    await waitForJoin(initialJoin.promise, this.joinTimeoutMs, this.groupId);
  }

  private attachConsumerListeners(): void {
    this.removeGroupJoin = this.consumer.on(this.consumer.events.GROUP_JOIN, ({ payload }) => {
      const assigned = payload.memberAssignment[this.topic] ?? [];
      const generation = this.lastGeneration === undefined ? 1 : this.lastGeneration + 1;
      this.lastGeneration = generation;
      const next: ConnectWorkerGroupAssignment = Object.freeze({
        groupId: payload.groupId,
        topic: this.topic,
        ready: true,
        memberId: payload.memberId,
        leaderId: payload.leaderId,
        isLeader: payload.isLeader,
        generation,
        partitions: Object.freeze([...new Set(assigned)].sort((left, right) => left - right)),
      });
      this.failure = undefined;
      this.setAssignment(next);
      this.initialJoin?.resolve();
    });
    this.removeHeartbeatListener = this.consumer.on(this.consumer.events.HEARTBEAT, ({ payload }) => {
      this.lastGeneration = payload.groupGenerationId;
      if (!this.assignment.ready || this.assignment.generation === payload.groupGenerationId) return;
      this.setAssignment({ ...this.assignment, generation: payload.groupGenerationId });
    });
    this.removeRebalancing = this.consumer.on(this.consumer.events.REBALANCING, () => {
      if (!this.closed) {
        this.setAssignment({
          groupId: this.groupId,
          topic: this.topic,
          ready: false,
          ...(this.assignment.generation === undefined ? {} : { generation: this.assignment.generation }),
          partitions: Object.freeze([]),
        });
      }
    });
    this.removeCrashListener = this.consumer.on(this.consumer.events.CRASH, ({ payload }) => {
      if (payload.restart) return;
      this.failure = payload.error;
      this.setAssignment({
        groupId: this.groupId,
        topic: this.topic,
        ready: false,
        ...(this.assignment.generation === undefined ? {} : { generation: this.assignment.generation }),
        partitions: Object.freeze([]),
      });
      this.initialJoin?.reject(payload.error);
    });
  }

  private async startConsumer(): Promise<void> {
    this.consumerRunning = true;
    this.runOperation = this.consumer.run({
      autoCommit: false,
      partitionsConsumedConcurrently: 1,
      eachMessage: async () => undefined,
    });
    void this.runOperation.catch((error: unknown) => {
      this.failure = error;
      this.setAssignment({
        groupId: this.groupId,
        topic: this.topic,
        ready: false,
        ...(this.assignment.generation === undefined ? {} : { generation: this.assignment.generation }),
        partitions: Object.freeze([]),
      });
      this.initialJoin?.reject(error);
    });
    await this.runOperation;
  }

  private setAssignment(assignment: ConnectWorkerGroupAssignment): void {
    this.assignment = Object.freeze({ ...assignment, partitions: Object.freeze([...assignment.partitions]) });
    for (const listener of this.listeners) {
      try {
        listener(this.assignment);
      } catch {
        // One worker listener cannot interrupt group assignment notifications.
      }
    }
  }

  private assertOpen(): void {
    if (this.closed) throw new ConnectDataError('Connect worker group is closed');
    if (this.failure !== undefined) {
      throw new ConnectDataError('Connect worker group stopped after a Kafka consumer failure', { cause: this.failure });
    }
  }

  private closeOnce(): Promise<void> {
    return this.lifecycle.run(async () => {
      const errors: unknown[] = [];
      this.removeGroupJoin?.();
      this.removeGroupJoin = undefined;
      this.removeHeartbeatListener?.();
      this.removeHeartbeatListener = undefined;
      this.removeRebalancing?.();
      this.removeRebalancing = undefined;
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
      if (this.adminConnected) {
        await this.admin.disconnect().catch((error: unknown) => errors.push(error));
        this.adminConnected = false;
      }
      if (errors.length > 0) throw new AggregateError(errors, 'Could not close Connect worker group resources');
    });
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

interface Deferred {
  readonly promise: Promise<void>;
  resolve(): void;
  reject(error: unknown): void;
}

function createDeferred(): Deferred {
  let resolvePromise: () => void = () => undefined;
  let rejectPromise: (error: unknown) => void = () => undefined;
  const promise = new Promise<void>((resolve, reject) => {
    resolvePromise = resolve;
    rejectPromise = reject;
  });
  void promise.catch(() => undefined);
  return {
    promise,
    resolve: resolvePromise,
    reject: rejectPromise,
  };
}

function validateOptions(options: KafkaJsConnectWorkerGroupOptions): void {
  if (typeof options.groupId !== 'string' || options.groupId.trim().length === 0) {
    throw new ConnectDataError('Connect worker groupId must be a non-empty string');
  }
  const topic = options.assignmentTopic ?? DEFAULT_ASSIGNMENT_TOPIC;
  if (!/^[a-zA-Z0-9._-]{1,249}$/.test(topic) || topic === '.' || topic === '..') {
    throw new ConnectDataError('Kafka worker assignment topic must be a valid Kafka topic name');
  }
  const timeout = options.joinTimeoutMs ?? DEFAULT_JOIN_TIMEOUT_MS;
  if (!Number.isSafeInteger(timeout) || timeout < 1 || timeout > MAX_TIMER_DELAY_MS) {
    throw new ConnectDataError(`Worker group join timeout must be between 1 and ${MAX_TIMER_DELAY_MS} ms`);
  }
  if (options.createTopic !== undefined) {
    const partitions = options.createTopic.partitions ?? DEFAULT_PARTITIONS;
    const replicationFactor = options.createTopic.replicationFactor ?? DEFAULT_REPLICATION_FACTOR;
    if (!Number.isSafeInteger(partitions) || partitions < 1 || partitions > 32_767) {
      throw new ConnectDataError('Worker assignment topic partitions must be a positive short integer');
    }
    if (!Number.isSafeInteger(replicationFactor) || replicationFactor < 1 || replicationFactor > 32_767) {
      throw new ConnectDataError('Worker assignment topic replication factor must be a positive short integer');
    }
  }
}

function stableHash(value: string): number {
  let hash = 2_166_136_261;
  for (const byte of Buffer.from(value, 'utf8')) hash = Math.imul(hash ^ byte, 16_777_619);
  return hash >>> 0;
}

async function waitForJoin(promise: Promise<void>, timeoutMs: number, groupId: string): Promise<void> {
  let timer: NodeJS.Timeout;
  const timeout = new Promise<never>((_resolve, reject) => {
    timer = setTimeout(() => reject(new ConnectDataError(`Timed out joining Kafka worker group ${groupId}`)), timeoutMs);
  });
  try {
    await Promise.race([promise, timeout]);
  } finally {
    clearTimeout(timer!);
  }
}
