/// <reference lib="esnext.disposable" preserve="true" />
import type { ConnectorConfig, ConnectorContext } from './connector.js';
import { ConnectDataError, RetriableConnectError } from './data.js';
import { connectRetryBackoff, createConnectErrorHandlingSettings, type ConnectConversionStage } from './error-handling.js';
import type { SinkConnector, SinkPartitionOffset, SinkTask, SinkTaskContext, TopicPartition } from './sink-connector.js';
import { SinkRecord } from './sink-record.js';
import type { TransformationChain } from './transforms.js';
import { validateConnectorConfig } from './connector-validation.js';
import type { WorkerTaskState, WorkerTaskStateChange } from './worker-state.js';
import { PauseGate } from './pause-gate.js';
import { ConnectorLifecycle } from './connector-lifecycle.js';

export interface SinkSubscription {
  readonly topics: readonly string[];
  readonly topicPattern?: string;
}

export interface SinkRecordSourceHandlers {
  onPartitionsAssigned(partitions: readonly TopicPartition[]): Promise<void>;
  onPartitionsRevoked(partitions: readonly TopicPartition[]): Promise<void>;
  processRecords(records: readonly SinkRecord[], options?: SinkRecordBatchOptions): Promise<void>;
  /**
   * Runs one converter call with the connector's error handling. Resolves to undefined when the failure is
   * tolerated; pass such records to processRecords as skippedRecords so their offsets are committed.
   */
  convert?<T>(
    record: SinkRecord,
    stage: ConnectConversionStage,
    operation: () => Promise<T>,
  ): Promise<{ readonly value: T } | undefined>;
}

export interface SinkRecordBatchOptions {
  /** Ends pending redelivery of the batch, for example because its partitions were lost. */
  readonly signal?: AbortSignal;
  /** Records dropped by a tolerated conversion failure. */
  readonly skippedRecords?: readonly SinkRecord[];
}

/** Transport plug-in used by a sink worker to subscribe, receive records and commit offsets. */
export interface SinkRecordSource {
  /** Run until the signal is aborted or the transport stops. Await each handler before delivering another event. */
  run(
    subscription: SinkSubscription,
    handlers: SinkRecordSourceHandlers,
    signal: AbortSignal,
  ): Promise<void>;
  commitOffsets(offsets: readonly SinkPartitionOffset[]): Promise<void>;
  pause(partitions: readonly TopicPartition[]): void;
  resume(partitions: readonly TopicPartition[]): void;
  /** Stop delivering records while keeping the transport available for a final offset commit. */
  stop(): Promise<void> | void;
  /** Release transport connections after task partition cleanup and shutdown. */
  close(): Promise<void> | void;
}

export type SinkErrorStage = ConnectConversionStage | 'TRANSFORMATION' | 'TASK_PUT';

export interface SinkRecordFailureReport {
  readonly connectorName?: string;
  readonly taskId: number;
  readonly record: SinkRecord;
  readonly error: unknown;
  readonly stage: SinkErrorStage;
  readonly log: boolean;
  readonly includeRecordInLog: boolean;
  readonly deadLetterQueue?: Readonly<{
    readonly topic: string;
    readonly replicationFactor: number;
    readonly contextHeaders: boolean;
  }>;
}

/** Host-provided sink error logging and dead-letter delivery. */
export interface SinkErrorReporter {
  report(failure: SinkRecordFailureReport): Promise<void> | void;
}

export interface SinkWorkerOptions {
  readonly connector: SinkConnector;
  readonly config: ConnectorConfig;
  /** Connector config passed to the connector lifecycle; defaults to config. */
  readonly connectorConfig?: ConnectorConfig;
  /** Resolves provider references in raw task configs immediately before task startup. */
  readonly transformTaskConfig?: (config: ConnectorConfig) => Promise<ConnectorConfig>;
  readonly source: SinkRecordSource;
  readonly transformations?: TransformationChain<SinkRecord>;
  readonly maxTasks?: number;
  /** Uses task configs committed by the connector owner instead of generating them locally. */
  readonly taskConfigs?: readonly ConnectorConfig[];
  /** Starts the connector lifecycle and generates task configs on this worker. Defaults to true. */
  readonly startConnector?: boolean;
  /** Selects the globally numbered task configs this worker owns. */
  readonly shouldRunTask?: (taskId: number) => boolean;
  /**
   * Total time to retry a RetriableConnectError before failing. Zero disables retries. When omitted, a batch the
   * task rejects with RetriableConnectError is delivered again until it succeeds, and errors.retry.timeout limits
   * conversion and transformation retries.
   */
  readonly retryTimeoutMs?: number;
  readonly retryDelayMs?: number;
  readonly errorReporter?: SinkErrorReporter;
  readonly onTaskReconfiguration?: () => void;
  readonly onTasksStarted?: (taskConfigs: readonly ConnectorConfig[]) => void | Promise<void>;
  readonly onTaskStateChange?: (change: WorkerTaskStateChange) => void;
  readonly onTopicsUsed?: (topics: readonly string[], taskId: number) => void;
}

export interface SinkWorkerRunOptions {
  readonly signal?: AbortSignal;
}

interface TaskRuntime {
  readonly taskId: number;
  readonly task: SinkTask;
  readonly context: SinkTaskContext;
  readonly assigned: Map<string, TopicPartition>;
  readonly currentOffsets: Map<string, SinkPartitionOffset>;
  readonly contextState: SinkTaskContextState;
  started: boolean;
}

interface SinkTaskBatch {
  readonly records: SinkRecord[];
  readonly positions: Map<string, SinkPartitionOffset>;
}

interface SinkTaskContextState {
  readonly assignments: Map<string, TopicPartition>;
  retryDelayMs: number;
  commitRequested: boolean;
}

const MAX_TIMER_DELAY_MS = 2_147_483_647;

/** Runs sink connector tasks against a transport that supplies decoded Connect records. */
export class SinkWorker {
  private readonly connector: SinkConnector;
  private readonly config: ConnectorConfig;
  private readonly connectorConfig: ConnectorConfig;
  private readonly transformTaskConfig: ((config: ConnectorConfig) => Promise<ConnectorConfig>) | undefined;
  private readonly source: SinkRecordSource;
  private readonly transformations: TransformationChain<SinkRecord> | undefined;
  private readonly maxTasks: number;
  private readonly providedTaskConfigs: readonly ConnectorConfig[] | undefined;
  private readonly startConnector: boolean;
  private readonly shouldRunTask: ((taskId: number) => boolean) | undefined;
  private readonly retryTimeoutMs: number;
  private readonly deliveryRetryTimeoutMs: number;
  private readonly retryDelayMs: number;
  private readonly retryUsesConnectBackoff: boolean;
  private readonly retryMaxDelayMs: number;
  private readonly errorTolerance: 'none' | 'all';
  private readonly errorLogEnabled: boolean;
  private readonly errorLogIncludeRecord: boolean;
  private readonly deadLetterQueueTopic: string | undefined;
  private readonly deadLetterQueueReplicationFactor: number;
  private readonly deadLetterQueueContextHeaders: boolean;
  private readonly errorReporter: SinkErrorReporter | undefined;
  private readonly onTaskReconfiguration: (() => void) | undefined;
  private readonly onTasksStarted: ((taskConfigs: readonly ConnectorConfig[]) => void) | undefined;
  private readonly onTaskStateChange: ((change: WorkerTaskStateChange) => void) | undefined;
  private readonly onTopicsUsed: ((topics: readonly string[], taskId: number) => void) | undefined;
  private readonly shutdown = new AbortController();
  private readonly pauseGate = new PauseGate();
  private readonly activeTaskIds = new Set<number>();
  private readonly taskForPartition = new Map<string, TaskRuntime>();
  private readonly sourcePartitions = new Map<string, TopicPartition>();
  private readonly connectorLifecycle = new ConnectorLifecycle<ConnectorContext>();
  private runOperation: Promise<void> | null = null;
  private sourceStopOperation: Promise<void> | null = null;
  private sourceCloseOperation: Promise<void> | null = null;
  private activeSignal: AbortSignal = this.shutdown.signal;
  private stopped = false;
  private sourceRunning = false;

  constructor(options: SinkWorkerOptions) {
    this.connector = options.connector;
    this.config = Object.freeze({ ...options.config });
    this.connectorConfig = Object.freeze({ ...(options.connectorConfig ?? options.config) });
    this.transformTaskConfig = options.transformTaskConfig;
    this.source = options.source;
    this.transformations = options.transformations;
    this.maxTasks = options.maxTasks ?? 1;
    this.providedTaskConfigs = options.taskConfigs === undefined
      ? undefined
      : Object.freeze(options.taskConfigs.map((config) => Object.freeze({ ...config })));
    this.startConnector = options.startConnector ?? true;
    this.shouldRunTask = options.shouldRunTask;
    const errorHandling = createConnectErrorHandlingSettings(options.config, {
      retryTimeoutMs: options.retryTimeoutMs ?? 0,
      retryDelayMs: options.retryDelayMs ?? 1000,
    });
    this.retryUsesConnectBackoff = errorHandling.retryUsesConnectBackoff;
    this.retryTimeoutMs = errorHandling.retryTimeoutMs;
    this.deliveryRetryTimeoutMs = options.retryTimeoutMs ?? -1;
    this.retryDelayMs = errorHandling.retryDelayMs;
    this.retryMaxDelayMs = errorHandling.retryMaxDelayMs;
    this.errorTolerance = errorHandling.tolerance;
    this.errorLogEnabled = errorHandling.logEnabled;
    this.errorLogIncludeRecord = errorHandling.logIncludeRecord;
    this.deadLetterQueueTopic = errorHandling.deadLetterQueueTopic;
    this.deadLetterQueueReplicationFactor = errorHandling.deadLetterQueueReplicationFactor;
    this.deadLetterQueueContextHeaders = errorHandling.deadLetterQueueContextHeaders;
    this.errorReporter = options.errorReporter;
    this.onTaskReconfiguration = options.onTaskReconfiguration;
    this.onTasksStarted = options.onTasksStarted;
    this.onTaskStateChange = options.onTaskStateChange;
    this.onTopicsUsed = options.onTopicsUsed;
    if (!Number.isSafeInteger(this.maxTasks) || this.maxTasks < 1) {
      throw new ConnectDataError('maxTasks must be a positive safe integer');
    }
    if (!this.startConnector && this.providedTaskConfigs === undefined) {
      throw new ConnectDataError('A sink task worker requires task configs from the connector owner');
    }
    if (this.retryTimeoutMs < -1 || !Number.isSafeInteger(this.retryTimeoutMs)) {
      throw new ConnectDataError('errors.retry.timeout must be -1 or a non-negative safe integer');
    }
    if (this.deliveryRetryTimeoutMs < -1 || !Number.isSafeInteger(this.deliveryRetryTimeoutMs)) {
      throw new ConnectDataError('retryTimeoutMs must be -1 or a non-negative safe integer');
    }
    validateTimer(this.retryDelayMs, 'retryDelayMs');
    validateTimer(this.retryMaxDelayMs, 'errors.retry.delay.max.ms');
    if (this.retryUsesConnectBackoff && this.retryMaxDelayMs < 1) {
      throw new ConnectDataError('errors.retry.delay.max.ms must be a positive integer');
    }
    if (this.errorReporter === undefined && (this.errorLogEnabled || this.deadLetterQueueTopic !== undefined)) {
      throw new ConnectDataError('Connect sink error logging or DLQ delivery requires an errorReporter');
    }
  }

  run(options: SinkWorkerRunOptions = {}): Promise<void> {
    if (this.stopped) return Promise.reject(new ConnectDataError('Sink worker is stopped'));
    if (this.runOperation !== null) return Promise.reject(new ConnectDataError('Sink worker can only run once'));
    this.activeSignal = options.signal === undefined
      ? this.shutdown.signal
      : AbortSignal.any([options.signal, this.shutdown.signal]);
    this.runOperation = this.runOnce(this.activeSignal);
    return this.runOperation;
  }

  async restartConnector(): Promise<void> {
    if (!this.startConnector) throw new ConnectDataError('This worker does not own the connector lifecycle');
    if (this.runOperation === null || this.activeSignal.aborted || this.stopped) {
      throw new ConnectDataError('Connector tasks must be running to restart only the connector');
    }
    await this.connectorLifecycle.restart(
      () => this.connector.stop(),
      async (context) => {
        if (this.activeSignal.aborted) throw this.activeSignal.reason;
        await this.connector.start(this.connectorConfig, context);
      },
    );
  }

  async stop(): Promise<void> {
    this.stopped = true;
    this.shutdown.abort(new Error('Sink worker stopped'));
    const errors: unknown[] = [];
    await this.stopSource().catch((error: unknown) => errors.push(error));
    if (this.runOperation !== null) await this.runOperation.catch((error: unknown) => errors.push(error));
    else {
      await this.stopConnector().catch((error: unknown) => errors.push(error));
      await this.closeSource().catch((error: unknown) => errors.push(error));
    }
    if (this.runOperation === null) {
      try {
        await this.transformations?.close();
      } catch (error) {
        errors.push(error);
      }
    }
    if (errors.length > 0) throw new AggregateError(errors, 'Could not stop sink worker resources');
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.stop();
  }

  pause(): void {
    this.pauseGate.pause();
    if (this.sourceRunning && this.sourcePartitions.size > 0) {
      this.source.pause([...this.sourcePartitions.values()]);
    }
    for (const taskId of this.activeTaskIds) this.onTaskStateChange?.({ taskId, state: 'PAUSED' });
  }

  resume(): void {
    this.pauseGate.resume();
    if (this.sourceRunning && this.sourcePartitions.size > 0) {
      this.source.resume([...this.sourcePartitions.values()]);
    }
    for (const taskId of this.activeTaskIds) this.onTaskStateChange?.({ taskId, state: 'RUNNING' });
  }

  private async runOnce(signal: AbortSignal): Promise<void> {
    if (signal.aborted) return;
    const runtimes: TaskRuntime[] = [];
    const taskStates = new Map<number, WorkerTaskState>();
    const setTaskState = (taskId: number, state: WorkerTaskState, error?: unknown): void => {
      const reportedState = state === 'RUNNING' && this.pauseGate.isPaused ? 'PAUSED' : state;
      if (taskStates.get(taskId) === reportedState) return;
      taskStates.set(taskId, reportedState);
      if (reportedState === 'RUNNING' || reportedState === 'PAUSED') this.activeTaskIds.add(taskId);
      else this.activeTaskIds.delete(taskId);
      this.onTaskStateChange?.({ taskId, state: reportedState, ...(error === undefined ? {} : { error }) });
    };
    let connectorStarted = false;
    let sourceStarted = false;
    let connectorError: Error | null = null;
    let primaryError: unknown;
    let hasPrimaryError = false;
    const context: ConnectorContext = {
      requestTaskReconfiguration: () => this.onTaskReconfiguration?.(),
      raiseError: (error) => {
        connectorError = error;
        this.shutdown.abort(error);
        void this.stopSource().catch(() => undefined);
      },
    };

    try {
      await validateConnectorConfig(this.connector, this.config);
      if (signal.aborted) throw signal.reason;
      const subscription = parseSubscription(this.config);
      if (this.startConnector) {
        connectorStarted = true;
        await this.connectorLifecycle.start(context, (connectorContext) => this.connector.start(this.connectorConfig, connectorContext));
      }
      const taskConfigs = this.providedTaskConfigs ?? await this.connector.taskConfigs(this.maxTasks);
      if (taskConfigs.length > this.maxTasks) {
        throw new ConnectDataError(`Connector returned ${taskConfigs.length} task configs for maxTasks=${this.maxTasks}`);
      }
      const factory = this.connector.taskFactory();
      for (const [taskId, taskConfig] of taskConfigs.entries()) {
        if (this.shouldRunTask !== undefined && !this.shouldRunTask(taskId)) continue;
        const runtimeTaskConfig = this.transformTaskConfig === undefined
          ? taskConfig
          : await this.transformTaskConfig(taskConfig);
        setTaskState(taskId, 'STARTING');
        const state: SinkTaskContextState = {
          assignments: new Map(),
          retryDelayMs: this.retryDelayMs,
          commitRequested: false,
        };
        const taskContext = createTaskContext(state, this.source);
        const runtime: TaskRuntime = {
          taskId,
          task: factory.create(),
          context: taskContext,
          assigned: new Map(),
          currentOffsets: new Map(),
          contextState: state,
          started: false,
        };
        runtimes.push(runtime);
        runtime.started = true;
        try {
          await runtime.task.start(Object.freeze({ ...runtimeTaskConfig }), runtime.context);
        } catch (error) {
          setTaskState(taskId, 'FAILED', error);
          throw error;
        }
        setTaskState(taskId, 'RUNNING');
      }

      if (this.startConnector) await this.onTasksStarted?.(taskConfigs);
      if (signal.aborted) throw signal.reason;
      if (runtimes.length === 0) {
        await waitForAbort(signal);
      } else {
        sourceStarted = true;
        this.sourceRunning = true;
        try {
          await this.source.run(subscription, {
            onPartitionsAssigned: (partitions) => this.onPartitionsAssigned(partitions, runtimes),
            onPartitionsRevoked: (partitions) => this.onPartitionsRevoked(partitions),
            processRecords: (records, batchOptions) => this.processRecords(records, batchOptions),
            convert: (record, stage, operation) => this.convert(record, stage, operation),
          }, signal);
        } finally {
          this.sourceRunning = false;
        }
      }
      if (connectorError !== null) throw connectorError;
      if (!signal.aborted) throw new ConnectDataError('Sink record source stopped unexpectedly');
    } catch (error) {
      if (connectorError !== null) {
        primaryError = connectorError;
        hasPrimaryError = true;
      } else if (!(signal.aborted && Object.is(error, signal.reason))) {
        primaryError = error;
        hasPrimaryError = true;
      }
      if (!signal.aborted) this.shutdown.abort(error);
    }

    if (hasPrimaryError) {
      for (const runtime of runtimes) {
        if (runtime.started && taskStates.get(runtime.taskId) !== 'FAILED') {
          setTaskState(runtime.taskId, 'FAILED', primaryError);
        }
      }
    }

    const stopErrors: unknown[] = [];
    if (sourceStarted) await this.stopSource().catch((error: unknown) => stopErrors.push(error));
    const assigned = [...this.sourcePartitions.values()];
    if (assigned.length > 0) await this.onPartitionsRevoked(assigned).catch((error: unknown) => stopErrors.push(error));
    for (const runtime of runtimes) {
      if (!runtime.started) continue;
      try {
        await runtime.task.stop();
      } catch (error) {
        stopErrors.push(error);
      }
      if (taskStates.get(runtime.taskId) !== 'FAILED') setTaskState(runtime.taskId, 'STOPPED');
    }
    if (connectorStarted) await this.stopConnector().catch((error: unknown) => stopErrors.push(error));
    try {
      await this.transformations?.close();
    } catch (error) {
      stopErrors.push(error);
    }
    await this.closeSource().catch((error: unknown) => stopErrors.push(error));
    if (hasPrimaryError && stopErrors.length > 0) {
      throw new AggregateError([primaryError, ...stopErrors], 'Sink worker run and shutdown both failed');
    }
    if (hasPrimaryError) throw primaryError;
    if (stopErrors.length > 0) throw new AggregateError(stopErrors, 'Could not stop sink worker resources');
  }

  private async onPartitionsAssigned(partitions: readonly TopicPartition[], runtimes: readonly TaskRuntime[]): Promise<void> {
    if (runtimes.length === 0 && partitions.length > 0) {
      throw new ConnectDataError('Sink record source assigned partitions but the connector created no tasks');
    }
    const unique = new Set<string>();
    const additions = new Map<TaskRuntime, TopicPartition[]>();
    for (const partition of partitions) {
      validatePartition(partition);
      const key = partitionKey(partition);
      if (unique.has(key) || this.sourcePartitions.has(key)) {
        throw new ConnectDataError(`Sink source assigned partition ${partition.topic}[${partition.partition}] more than once`);
      }
      unique.add(key);
      const taskIndex = stablePartitionHash(key) % runtimes.length;
      const runtime = runtimes[taskIndex]!;
      const assigned = additions.get(runtime) ?? [];
      assigned.push(Object.freeze({ ...partition }));
      additions.set(runtime, assigned);
    }

    for (const [runtime, assigned] of additions) {
      for (const partition of assigned) {
        const key = partitionKey(partition);
        runtime.assigned.set(key, partition);
        runtime.contextState.assignments.set(key, partition);
        this.taskForPartition.set(key, runtime);
        this.sourcePartitions.set(key, partition);
      }
      try {
        await runtime.task.open?.(Object.freeze(assigned));
      } catch (error) {
        let closeError: unknown;
        try {
          await runtime.task.close?.(Object.freeze(assigned));
        } catch (failure) {
          closeError = failure;
        }
        for (const partition of assigned) this.removeAssignment(partition);
        if (closeError !== undefined) {
          throw new AggregateError([error, closeError], 'Sink task partition open and cleanup both failed');
        }
        throw error;
      }
    }
    for (const [runtime, assigned] of additions) {
      this.onTopicsUsed?.(Object.freeze([...new Set(assigned.map((partition) => partition.topic))]), runtime.taskId);
    }
    if (this.pauseGate.isPaused && partitions.length > 0) this.source.pause(partitions);
  }

  private async onPartitionsRevoked(partitions: readonly TopicPartition[]): Promise<void> {
    const revokedByTask = new Map<TaskRuntime, TopicPartition[]>();
    for (const partition of partitions) {
      const key = partitionKey(partition);
      const runtime = this.taskForPartition.get(key);
      if (runtime === undefined) continue;
      const revoked = revokedByTask.get(runtime) ?? [];
      revoked.push(runtime.assigned.get(key)!);
      revokedByTask.set(runtime, revoked);
    }

    const errors: unknown[] = [];
    for (const [runtime, revoked] of revokedByTask) {
      try {
        const positions = revoked
          .map((partition) => runtime.currentOffsets.get(partitionKey(partition)))
          .filter((entry): entry is SinkPartitionOffset => entry !== undefined);
        if (positions.length > 0) await this.flushAndCommit(runtime, positions);
      } catch (error) {
        errors.push(error);
      }
      try {
        await runtime.task.close?.(Object.freeze(revoked));
      } catch (error) {
        errors.push(error);
      }
      for (const partition of revoked) this.removeAssignment(partition);
    }
    if (errors.length > 0) throw new AggregateError(errors, 'Could not close sink task partitions');
  }

  private runtimeFor(record: SinkRecord): TaskRuntime {
    if (!(record instanceof SinkRecord)) throw new ConnectDataError('Sink record source must provide SinkRecord instances');
    const partition = { topic: record.originalTopic, partition: record.originalKafkaPartition };
    const runtime = this.taskForPartition.get(partitionKey(partition));
    if (runtime === undefined) {
      throw new ConnectDataError(`Received record for unassigned partition ${partition.topic}[${partition.partition}]`);
    }
    return runtime;
  }

  private async convert<T>(
    record: SinkRecord,
    stage: ConnectConversionStage,
    operation: () => Promise<T>,
  ): Promise<{ readonly value: T } | undefined> {
    const runtime = this.runtimeFor(record);
    try {
      return { value: await this.withRetry(operation, this.activeSignal) };
    } catch (error) {
      if (this.activeSignal.aborted) throw this.activeSignal.reason;
      if (!await this.handleSinkRecordFailure(runtime, record, error, stage)) throw error;
      return undefined;
    }
  }

  private async processRecords(records: readonly SinkRecord[], options: SinkRecordBatchOptions = {}): Promise<void> {
    const signal = options.signal === undefined
      ? this.activeSignal
      : AbortSignal.any([this.activeSignal, options.signal]);
    await this.pauseGate.wait(signal);
    if (this.activeSignal.aborted) return;
    if (signal.aborted) throw signal.reason;
    if (!Array.isArray(records)) throw new ConnectDataError('Sink record source must provide an array of records');
    const skipped = new Set(options.skippedRecords);
    const batches = new Map<TaskRuntime, SinkTaskBatch>();
    for (const record of [...skipped, ...records]) {
      const runtime = this.runtimeFor(record);
      const originalPartition = Object.freeze({
        topic: record.originalTopic,
        partition: record.originalKafkaPartition,
      });
      const key = partitionKey(originalPartition);
      const batch = batches.get(runtime) ?? {
        records: [] as SinkRecord[],
        positions: new Map<string, SinkPartitionOffset>(),
      };
      let transformed: SinkRecord | null;
      try {
        transformed = skipped.has(record)
          ? null
          : this.transformations === undefined
            ? record
            : await this.withRetry(() => this.transformations!.applyAsync(record), signal);
      } catch (error) {
        if (signal.aborted) throw signal.reason;
        if (!await this.handleSinkRecordFailure(runtime, record, error, 'TRANSFORMATION')) throw error;
        transformed = null;
      }
      if (transformed !== null) {
        batch.records.push(transformed);
      }
      const nextOffset = record.originalKafkaOffset + 1n;
      const previousPosition = batch.positions.get(key) ?? runtime.currentOffsets.get(key);
      batch.positions.set(key, {
        partition: originalPartition,
        offset: Object.freeze({ offset: previousPosition === undefined || nextOffset > previousPosition.offset.offset
          ? nextOffset
          : previousPosition.offset.offset }),
      });
      batches.set(runtime, batch);
    }

    // Every task has to settle first, because a failure closes and stops all of them.
    const results = await Promise.allSettled([...batches].map(([runtime, batch]) => this.deliver(runtime, batch, signal)));
    const failure = results.find((result) => result.status === 'rejected');
    if (failure !== undefined) throw failure.reason;
  }

  private async deliver(runtime: TaskRuntime, batch: SinkTaskBatch, signal: AbortSignal): Promise<void> {
    const deadline = this.deliveryRetryTimeoutMs < 0
      ? Number.POSITIVE_INFINITY
      : Date.now() + this.deliveryRetryTimeoutMs;
    Object.freeze(batch.records);
    while (true) {
      try {
        // A failed put or flush may have written only part of the batch, so both are repeated before the commit.
        if (batch.records.length > 0) await runtime.task.put(batch.records);
        const positions = new Map([...runtime.currentOffsets, ...batch.positions]);
        await this.flushAndCommit(runtime, [...positions.values()]);
        for (const [key, position] of batch.positions) runtime.currentOffsets.set(key, position);
        return;
      } catch (error) {
        if (!(error instanceof RetriableConnectError)) throw error;
        if (signal.aborted) throw signal.reason;
        const now = Date.now();
        if (now >= deadline) throw error;
        await wait(Math.min(runtime.contextState.retryDelayMs, deadline - now), signal);
        if (signal.aborted) throw signal.reason;
      }
    }
  }

  private async flushAndCommit(runtime: TaskRuntime, offsets: readonly SinkPartitionOffset[]): Promise<void> {
    const offered = new Map(offsets.map((entry) => [partitionKey(entry.partition), entry]));
    let safeOffsets: readonly SinkPartitionOffset[];
    if (runtime.task.preCommit !== undefined) {
      safeOffsets = await runtime.task.preCommit(Object.freeze([...offsets]));
    } else {
      await runtime.task.flush?.(Object.freeze([...offsets]));
      safeOffsets = offsets;
    }
    if (!Array.isArray(safeOffsets)) throw new ConnectDataError('Sink task preCommit must return an array of offsets');
    const seen = new Set<string>();
    for (const entry of safeOffsets) {
      validatePartition(entry.partition);
      if (typeof entry.offset.offset !== 'bigint' || entry.offset.offset < 0n) {
        throw new ConnectDataError('Sink task returned an invalid committed offset');
      }
      const key = partitionKey(entry.partition);
      const maximum = offered.get(key);
      if (maximum === undefined || seen.has(key) || entry.offset.offset > maximum.offset.offset) {
        throw new ConnectDataError('Sink task preCommit returned an unknown, duplicate or unsafe offset');
      }
      seen.add(key);
    }
    if (safeOffsets.length > 0) await this.source.commitOffsets(Object.freeze([...safeOffsets]));
    runtime.contextState.commitRequested = false;
  }

  private async withRetry<T>(operation: () => Promise<T> | T, signal: AbortSignal): Promise<T> {
    const startedAt = Date.now();
    const deadline = this.retryTimeoutMs < 0 ? Number.POSITIVE_INFINITY : startedAt + this.retryTimeoutMs;
    let attempt = 0;
    while (true) {
      try {
        return await operation();
      } catch (error) {
        const now = Date.now();
        if (!(error instanceof RetriableConnectError) || this.retryTimeoutMs === 0 || now >= deadline || signal.aborted) {
          throw error;
        }
        const delay = this.retryUsesConnectBackoff
          ? connectRetryBackoff(attempt++, this.retryMaxDelayMs)
          : this.retryDelayMs;
        await wait(Math.min(delay, Math.max(0, deadline - now)), signal);
        if (signal.aborted) throw error;
      }
    }
  }

  private async handleSinkRecordFailure(
    runtime: TaskRuntime,
    record: SinkRecord,
    error: unknown,
    stage: SinkErrorStage,
  ): Promise<boolean> {
    if (this.errorLogEnabled || this.deadLetterQueueTopic !== undefined) {
      const deadLetterQueue = this.deadLetterQueueTopic === undefined
        ? undefined
        : Object.freeze({
          topic: this.deadLetterQueueTopic,
          replicationFactor: this.deadLetterQueueReplicationFactor,
          contextHeaders: this.deadLetterQueueContextHeaders,
        });
      await this.errorReporter!.report(Object.freeze({
        ...(typeof this.config['name'] === 'string' ? { connectorName: this.config['name'] } : {}),
        taskId: runtime.taskId,
        record,
        error,
        stage,
        log: this.errorLogEnabled,
        includeRecordInLog: this.errorLogIncludeRecord,
        ...(deadLetterQueue === undefined ? {} : { deadLetterQueue }),
      }));
    }
    if (this.activeSignal.aborted || this.errorTolerance !== 'all') return false;
    return stage !== 'TASK_PUT' && error instanceof Error;
  }

  private removeAssignment(partition: TopicPartition): void {
    const key = partitionKey(partition);
    const runtime = this.taskForPartition.get(key);
    runtime?.assigned.delete(key);
    runtime?.contextState.assignments.delete(key);
    runtime?.currentOffsets.delete(key);
    this.taskForPartition.delete(key);
    this.sourcePartitions.delete(key);
  }

  private stopSource(): Promise<void> {
    this.sourceStopOperation ??= Promise.resolve().then(() => this.source.stop());
    return this.sourceStopOperation;
  }

  private closeSource(): Promise<void> {
    this.sourceCloseOperation ??= Promise.resolve().then(() => this.source.close());
    return this.sourceCloseOperation;
  }

  private stopConnector(): Promise<void> {
    if (!this.startConnector) return Promise.resolve();
    return this.connectorLifecycle.stop(() => this.connector.stop());
  }
}

async function waitForAbort(signal: AbortSignal): Promise<void> {
  if (signal.aborted) return;
  await new Promise<void>((resolve) => {
    const onAbort = (): void => {
      signal.removeEventListener('abort', onAbort);
      resolve();
    };
    signal.addEventListener('abort', onAbort, { once: true });
    if (signal.aborted) onAbort();
  });
}

function parseSubscription(config: ConnectorConfig): SinkSubscription {
  const configuredTopics = config['topics'];
  const configuredPattern = config['topics.regex'];
  const topics = configuredTopics === undefined
    ? []
    : configuredTopics.split(',').map((topic) => topic.trim()).filter((topic) => topic.length > 0);
  if (topics.length > 0 && configuredPattern !== undefined && configuredPattern.trim().length > 0) {
    throw new ConnectDataError('Configure either topics or topics.regex, not both');
  }
  if (configuredPattern !== undefined && configuredPattern.trim().length > 0) {
    try {
      new RegExp(configuredPattern);
    } catch (error) {
      throw new ConnectDataError('topics.regex is not a valid regular expression', { cause: error });
    }
    return Object.freeze({ topics: Object.freeze([]), topicPattern: configuredPattern });
  }
  if (topics.length === 0) throw new ConnectDataError('Sink connector must configure topics or topics.regex');
  return Object.freeze({ topics: Object.freeze([...new Set(topics)]) });
}

function createTaskContext(state: SinkTaskContextState, source: SinkRecordSource): SinkTaskContext {
  return Object.freeze({
    assignments: () => Object.freeze([...state.assignments.values()]),
    timeout(milliseconds: number) {
      validateTimer(milliseconds, 'SinkTaskContext timeout');
      state.retryDelayMs = milliseconds;
    },
    requestCommit() {
      state.commitRequested = true;
    },
    pause(partitions: readonly TopicPartition[]) {
      validateTaskPartitions(partitions, state);
      source.pause(Object.freeze([...partitions]));
    },
    resume(partitions: readonly TopicPartition[]) {
      validateTaskPartitions(partitions, state);
      source.resume(Object.freeze([...partitions]));
    },
  });
}

function validateTaskPartitions(partitions: readonly TopicPartition[], state: SinkTaskContextState): void {
  for (const partition of partitions) {
    validatePartition(partition);
    if (!state.assignments.has(partitionKey(partition))) {
      throw new ConnectDataError(`Sink task does not own partition ${partition.topic}[${partition.partition}]`);
    }
  }
}

function validatePartition(partition: TopicPartition): void {
  if (typeof partition.topic !== 'string' || partition.topic.length === 0 ||
    !Number.isSafeInteger(partition.partition) || partition.partition < 0) {
    throw new ConnectDataError('Sink topic partitions require a topic name and a non-negative safe partition');
  }
}

function partitionKey(partition: TopicPartition): string {
  return JSON.stringify([partition.topic, partition.partition]);
}

function stablePartitionHash(value: string): number {
  let hash = 2_166_136_261;
  for (let index = 0; index < value.length; index++) {
    hash ^= value.charCodeAt(index);
    hash = Math.imul(hash, 16_777_619);
  }
  return hash >>> 0;
}

function validateTimer(value: number, name: string): void {
  if (!Number.isSafeInteger(value) || value < 0 || value > MAX_TIMER_DELAY_MS) {
    throw new ConnectDataError(`${name} must be an integer between 0 and ${MAX_TIMER_DELAY_MS}`);
  }
}

async function wait(milliseconds: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted) return;
  await new Promise<void>((resolve) => {
    const timer = setTimeout(done, milliseconds);
    signal.addEventListener('abort', done, { once: true });
    function done(): void {
      clearTimeout(timer);
      signal.removeEventListener('abort', done);
      resolve();
    }
  });
}
