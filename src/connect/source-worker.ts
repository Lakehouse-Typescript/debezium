/// <reference lib="esnext.disposable" preserve="true" />
import { isDeepStrictEqual } from 'node:util';
import type {
  ConnectorConfig,
  SourceConnector,
  SourceConnectorContext,
  SourceOffset,
  SourceTask,
  SourceTaskContext,
} from './connector.js';
import { ConnectDataError, RetriableConnectError } from './data.js';
import {
  connectRetryBackoff,
  createConnectErrorHandlingSettings,
  type ConnectConversionStage,
  type ConnectErrorHandlingSettings,
} from './error-handling.js';
import { canonicalSourcePartition, type SourceOffsetStore } from './offset-store.js';
import type { SourceRecord } from './record.js';
import type { TransformationChain } from './transforms.js';
import { validateConnectorConfig } from './connector-validation.js';
import type { WorkerTaskState, WorkerTaskStateChange } from './worker-state.js';
import { PauseGate } from './pause-gate.js';
import { ConnectorLifecycle } from './connector-lifecycle.js';
import { InProcessSignalChannel, parseStandardSignalCommand, warnIgnoredSignal } from './signals.js';
import { SchemaNameAdjuster } from './schema-name-adjuster.js';

export interface SourceRecordCommit {
  readonly record: SourceRecord;
  readonly sourceOffset?: SourceOffset;
}

/** Carries the source records a writer durably accepted before a later write failed. */
export class SourceRecordWriterError extends Error {
  readonly commits: readonly SourceRecordCommit[];
  readonly originalError: unknown;

  constructor(commits: readonly SourceRecordCommit[], originalError: unknown) {
    const message = originalError instanceof Error ? originalError.message : String(originalError);
    super(`Source record writer failed: ${message}`, { cause: originalError });
    this.name = 'SourceRecordWriterError';
    this.commits = Object.freeze(commits.map((commit) => Object.freeze({ ...commit })));
    this.originalError = originalError;
  }
}

/**
 * Runs one converter call with the connector's error handling. Resolves to undefined when the failure is tolerated;
 * the writer then skips the record and still reports it as committed.
 */
export type SourceConversionHandler = <T>(
  record: SourceRecord,
  stage: ConnectConversionStage,
  operation: () => Promise<T> | T,
) => Promise<{ readonly value: T } | undefined>;

export interface SourceRecordWriter {
  start?(): Promise<void> | void;
  /** Called before start when the connector configures error handling that covers converters. */
  useConversionHandler?(handler: SourceConversionHandler): void;
  writeBatch(records: readonly SourceRecord[]): Promise<void | readonly SourceRecordCommit[]>;
  close?(): Promise<void> | void;
}

export interface SourceRecordFailureReport {
  readonly connectorName?: string;
  readonly taskId: number;
  readonly record: SourceRecord;
  readonly error: unknown;
  readonly stage: ConnectConversionStage | 'TRANSFORMATION';
  readonly log: boolean;
  readonly includeRecordInLog: boolean;
  readonly deadLetterQueue?: Readonly<{
    readonly topic: string;
    readonly replicationFactor: number;
    readonly contextHeaders: boolean;
  }>;
}

/** Host-provided source error logging and dead-letter delivery. */
export interface SourceErrorReporter {
  report(failure: SourceRecordFailureReport): Promise<void> | void;
}

export interface SourceWorkerOptions {
  readonly connector: SourceConnector;
  readonly config: ConnectorConfig;
  /** Connector config passed to the connector lifecycle; defaults to config. */
  readonly connectorConfig?: ConnectorConfig;
  /** Resolves provider references in raw task configs immediately before task startup. */
  readonly transformTaskConfig?: (config: ConnectorConfig) => Promise<ConnectorConfig>;
  readonly offsets: SourceOffsetStore;
  readonly writer: SourceRecordWriter;
  readonly transformations?: TransformationChain<SourceRecord>;
  readonly errorReporter?: SourceErrorReporter;
  readonly signalChannel?: InProcessSignalChannel;
  readonly maxTasks?: number;
  /** Uses task configs committed by the connector owner instead of generating them locally. */
  readonly taskConfigs?: readonly ConnectorConfig[];
  /** Starts the connector lifecycle and generates task configs on this worker. Defaults to true. */
  readonly startConnector?: boolean;
  /** Selects the globally numbered task configs this worker owns. */
  readonly shouldRunTask?: (taskId: number) => boolean;
  readonly idlePollIntervalMs?: number;
  readonly onTaskReconfiguration?: () => void;
  readonly onTasksStarted?: (taskConfigs: readonly ConnectorConfig[]) => void | Promise<void>;
  readonly onConnectorStarted?: () => void | Promise<void>;
  readonly onConnectorStopped?: () => void | Promise<void>;
  readonly onTaskStarted?: (taskId: number) => void | Promise<void>;
  readonly onTaskStopped?: (taskId: number) => void | Promise<void>;
  readonly onPollingStarted?: () => void | Promise<void>;
  readonly onPollingStopped?: () => void | Promise<void>;
  readonly onTaskStateChange?: (change: WorkerTaskStateChange) => void;
  readonly onTopicsUsed?: (topics: readonly string[], taskId: number) => void;
}

export interface SourceWorkerRunOptions {
  readonly signal?: AbortSignal;
}

const MAX_TIMER_DELAY_MS = 2_147_483_647;
const DEFAULT_MAX_BATCH_SIZE = 2048;
const DEFAULT_POLL_INTERVAL_MS = 500n;
const MAX_POLL_INTERVAL_MS = 5000n;
const MAX_LONG_VALUE = (1n << 63n) - 1n;

export class SourceWorker {
  private readonly connector: SourceConnector;
  private readonly config: ConnectorConfig;
  private readonly connectorConfig: ConnectorConfig;
  private readonly transformTaskConfig: ((config: ConnectorConfig) => Promise<ConnectorConfig>) | undefined;
  private readonly offsets: SourceOffsetStore;
  private readonly writer: SourceRecordWriter;
  private readonly transformations: TransformationChain<SourceRecord> | undefined;
  private readonly errorHandling: ConnectErrorHandlingSettings;
  private readonly errorReporter: SourceErrorReporter | undefined;
  private readonly schemaNameAdjuster: SchemaNameAdjuster;
  private readonly origins = new WeakMap<SourceRecord, { readonly record: SourceRecord; readonly taskId: number }>();
  readonly signalChannel: InProcessSignalChannel;
  private readonly maxTasks: number;
  private readonly providedTaskConfigs: readonly ConnectorConfig[] | undefined;
  private readonly startConnector: boolean;
  private readonly shouldRunTask: ((taskId: number) => boolean) | undefined;
  private readonly idlePollIntervalMs: number;
  private readonly onTaskReconfiguration: (() => void) | undefined;
  private readonly onTasksStarted: ((taskConfigs: readonly ConnectorConfig[]) => void) | undefined;
  private readonly onConnectorStarted: (() => void | Promise<void>) | undefined;
  private readonly onConnectorStopped: (() => void | Promise<void>) | undefined;
  private readonly onTaskStarted: ((taskId: number) => void | Promise<void>) | undefined;
  private readonly onTaskStopped: ((taskId: number) => void | Promise<void>) | undefined;
  private readonly onPollingStarted: (() => void | Promise<void>) | undefined;
  private readonly onPollingStopped: (() => void | Promise<void>) | undefined;
  private readonly onTaskStateChange: ((change: WorkerTaskStateChange) => void) | undefined;
  private readonly onTopicsUsed: ((topics: readonly string[], taskId: number) => void) | undefined;
  private readonly shutdown = new AbortController();
  private readonly pauseGate = new PauseGate();
  private readonly activeTaskIds = new Set<number>();
  private readonly connectorLifecycle = new ConnectorLifecycle<SourceConnectorContext>();
  private readonly maxBatchSize: number;
  private runOperation: Promise<void> | null = null;
  private writerCloseOperation: Promise<void> | null = null;
  private activeSignal: AbortSignal = this.shutdown.signal;
  private stopped = false;

  constructor(options: SourceWorkerOptions) {
    this.connector = options.connector;
    this.config = Object.freeze({ ...options.config });
    this.connectorConfig = Object.freeze({ ...(options.connectorConfig ?? options.config) });
    this.transformTaskConfig = options.transformTaskConfig;
    this.offsets = options.offsets;
    this.writer = options.writer;
    this.transformations = options.transformations;
    this.errorHandling = createConnectErrorHandlingSettings(options.config);
    this.errorReporter = options.errorReporter;
    if (this.errorReporter === undefined &&
      (this.errorHandling.logEnabled || this.errorHandling.deadLetterQueueTopic !== undefined)) {
      throw new ConnectDataError('Connect source error logging or DLQ delivery requires an errorReporter');
    }
    this.schemaNameAdjuster = new SchemaNameAdjuster(options.config);
    this.signalChannel = options.signalChannel ?? new InProcessSignalChannel();
    this.maxTasks = options.maxTasks ?? 1;
    this.maxBatchSize = positiveIntegerConfig(
      options.config['max.batch.size'],
      'max.batch.size',
      DEFAULT_MAX_BATCH_SIZE,
      2_147_483_647,
    );
    this.providedTaskConfigs = options.taskConfigs === undefined
      ? undefined
      : Object.freeze(options.taskConfigs.map((config) => Object.freeze({ ...config })));
    this.startConnector = options.startConnector ?? true;
    this.shouldRunTask = options.shouldRunTask;
    this.idlePollIntervalMs = options.idlePollIntervalMs ?? pollIntervalConfig(options.config['poll.interval.ms']);
    if (!this.startConnector && this.providedTaskConfigs === undefined) {
      throw new ConnectDataError('A source task worker requires task configs from the connector owner');
    }
    this.onTaskReconfiguration = options.onTaskReconfiguration;
    this.onTasksStarted = options.onTasksStarted;
    this.onConnectorStarted = options.onConnectorStarted;
    this.onConnectorStopped = options.onConnectorStopped;
    this.onTaskStarted = options.onTaskStarted;
    this.onTaskStopped = options.onTaskStopped;
    this.onPollingStarted = options.onPollingStarted;
    this.onPollingStopped = options.onPollingStopped;
    this.onTaskStateChange = options.onTaskStateChange;
    this.onTopicsUsed = options.onTopicsUsed;
    if (!Number.isSafeInteger(this.maxTasks) || this.maxTasks < 1) {
      throw new ConnectDataError('maxTasks must be a positive safe integer');
    }
    if (!Number.isSafeInteger(this.idlePollIntervalMs) || this.idlePollIntervalMs < 0 ||
      this.idlePollIntervalMs > MAX_TIMER_DELAY_MS) {
      throw new ConnectDataError(`idlePollIntervalMs must be an integer between 0 and ${MAX_TIMER_DELAY_MS}`);
    }
  }

  run(options: SourceWorkerRunOptions = {}): Promise<void> {
    if (this.stopped) return Promise.reject(new ConnectDataError('Source worker is stopped'));
    if (this.runOperation !== null) return Promise.reject(new ConnectDataError('Source worker can only run once'));
    const signal = options.signal === undefined
      ? this.shutdown.signal
      : AbortSignal.any([options.signal, this.shutdown.signal]);
    this.activeSignal = signal;
    this.runOperation = this.runOnce(signal);
    return this.runOperation;
  }

  async restartConnector(): Promise<void> {
    if (!this.startConnector) throw new ConnectDataError('This worker does not own the connector lifecycle');
    if (this.runOperation === null || this.activeSignal.aborted || this.stopped) {
      throw new ConnectDataError('Connector tasks must be running to restart only the connector');
    }
    await this.connectorLifecycle.restart(
      async () => {
        await this.connector.stop();
        await this.onConnectorStopped?.();
      },
      async (context) => {
        if (this.activeSignal.aborted) throw this.activeSignal.reason;
        await this.connector.start(this.connectorConfig, context);
        await this.onConnectorStarted?.();
      },
    );
  }

  async stop(): Promise<void> {
    this.stopped = true;
    this.shutdown.abort(new Error('Source worker stopped'));
    this.signalChannel.close();
    if (this.runOperation === null) {
      const errors: unknown[] = [];
      await this.stopConnector().catch((error: unknown) => errors.push(error));
      await this.closeWriter().catch((error: unknown) => errors.push(error));
      await this.transformations?.close().catch((error: unknown) => errors.push(error));
      if (errors.length > 0) throw new AggregateError(errors, 'Could not stop source worker resources');
    } else {
      await this.runOperation.catch(() => undefined);
    }
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.stop();
  }

  pause(): void {
    this.pauseGate.pause();
    for (const taskId of this.activeTaskIds) this.onTaskStateChange?.({ taskId, state: 'PAUSED' });
  }

  resume(): void {
    this.pauseGate.resume();
    for (const taskId of this.activeTaskIds) this.onTaskStateChange?.({ taskId, state: 'RUNNING' });
  }

  private async runOnce(signal: AbortSignal): Promise<void> {
    if (signal.aborted) {
      this.signalChannel.close();
      const errors: unknown[] = [];
      await this.closeWriter().catch((error: unknown) => errors.push(error));
      await this.transformations?.close().catch((error: unknown) => errors.push(error));
      if (errors.length > 0) throw new AggregateError(errors, 'Could not stop source worker resources');
      return;
    }
    const tasks: SourceTask[] = [];
    const taskIds = new Map<SourceTask, number>();
    const taskContexts = new Map<SourceTask, SourceTaskContext>();
    const signalOperations = new Map<SourceTask, Promise<void>>();
    const taskStates = new Map<number, WorkerTaskState>();
    const setTaskState = (taskId: number, state: WorkerTaskState, error?: unknown): void => {
      const reportedState = state === 'RUNNING' && this.pauseGate.isPaused ? 'PAUSED' : state;
      if (taskStates.get(taskId) === reportedState) return;
      taskStates.set(taskId, reportedState);
      if (reportedState === 'RUNNING' || reportedState === 'PAUSED') this.activeTaskIds.add(taskId);
      else this.activeTaskIds.delete(taskId);
      this.onTaskStateChange?.({ taskId, state: reportedState, ...(error === undefined ? {} : { error }) });
    };
    const startedTasks: SourceTask[] = [];
    const completedTaskStarts = new Set<SourceTask>();
    let connectorStarted = false;
    let connectorStartCompleted = false;
    let pollingStarted = false;
    let pollingOperations: Promise<void>[] = [];
    let primaryError: unknown;
    let hasPrimaryError = false;
    let connectorError: Error | null = null;
    const context = {
      sourceOffsets: this.offsets,
      requestTaskReconfiguration: () => this.onTaskReconfiguration?.(),
      raiseError: (error: Error) => {
        connectorError = error;
        this.shutdown.abort(error);
      },
    };

    try {
      await validateConnectorConfig(this.connector, this.config);
      if (signal.aborted) throw signal.reason;
      if (this.errorHandling.tolerance === 'all' || this.errorHandling.retryTimeoutMs !== 0 ||
        this.errorHandling.logEnabled || this.errorHandling.deadLetterQueueTopic !== undefined) {
        this.writer.useConversionHandler?.((record, stage, operation) => this.convert(record, stage, operation, signal));
      }
      await this.writer.start?.();
      if (signal.aborted) throw signal.reason;
      if (this.startConnector) {
        connectorStarted = true;
        await this.connectorLifecycle.start(context, (connectorContext) => this.connector.start(this.connectorConfig, connectorContext));
        connectorStartCompleted = true;
        await this.onConnectorStarted?.();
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
        const task = factory.create();
        tasks.push(task);
        taskIds.set(task, taskId);
        setTaskState(taskId, 'STARTING');
        taskContexts.set(task, {
          config: Object.freeze({ ...runtimeTaskConfig }),
          offsets: this.offsets,
          sourceOffsets: this.offsets,
          signal,
          signalChannel: this.signalChannel.createReader(),
          requestTaskReconfiguration: context.requestTaskReconfiguration,
          raiseError: context.raiseError,
        });
      }
      this.signalChannel.activateReaders();
      for (const task of tasks) {
        const taskContext = taskContexts.get(task);
        if (task === undefined || taskContext === undefined) continue;
        const taskId = taskIds.get(task)!;
        startedTasks.push(task);
        try {
          await task.start(taskContext.config, taskContext);
        } catch (error) {
          setTaskState(taskId, 'FAILED', error);
          throw error;
        }
        setTaskState(taskId, 'RUNNING');
        completedTaskStarts.add(task);
        await this.onTaskStarted?.(taskId);
      }
      for (const task of startedTasks) {
        if (task.handleSignal === undefined) continue;
        const taskContext = taskContexts.get(task);
        if (taskContext?.signalChannel === undefined) continue;
        signalOperations.set(task, this.consumeTaskSignals(
          task,
          taskContext.signalChannel,
          signal,
        ));
      }
      if (this.startConnector) await this.onTasksStarted?.(taskConfigs);
      await this.onPollingStarted?.();
      pollingStarted = true;
      if (startedTasks.length === 0) {
        await waitForAbort(signal);
      } else {
        pollingOperations = startedTasks.map(async (task) => {
          const taskId = taskIds.get(task)!;
          try {
            await this.pollTask(task, signal, taskId);
            setTaskState(taskId, 'STOPPED');
          } catch (error) {
            if (signal.aborted && Object.is(error, signal.reason)) {
              setTaskState(taskId, 'STOPPED');
              return;
            }
            setTaskState(taskId, 'FAILED', error);
            throw error;
          } finally {
            taskContexts.get(task)?.signalChannel?.close();
          }
        });
        await Promise.all(pollingOperations);
      }
      if (connectorError !== null) throw connectorError;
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

    const stopErrors: unknown[] = [];
    for (const result of await Promise.allSettled(startedTasks.map(async (task) => {
      taskContexts.get(task)?.signalChannel?.close();
      try {
        await task.stop();
      } finally {
        await signalOperations.get(task)?.catch(() => undefined);
      }
      if (completedTaskStarts.has(task)) await this.onTaskStopped?.(taskIds.get(task)!);
    }))) {
      if (result.status === 'rejected') stopErrors.push(result.reason);
    }
    await Promise.allSettled(pollingOperations);
    if (pollingStarted) {
      await Promise.resolve().then(() => this.onPollingStopped?.()).catch((error: unknown) => stopErrors.push(error));
    }
    for (const task of startedTasks) {
      const taskId = taskIds.get(task)!;
      if (taskStates.get(taskId) !== 'FAILED') setTaskState(taskId, 'STOPPED');
    }
    this.signalChannel.close();
    if (connectorStarted) {
      try {
        await this.stopConnector();
        if (connectorStartCompleted) await this.onConnectorStopped?.();
      } catch (error) {
        stopErrors.push(error);
      }
    }
    try {
      await this.transformations?.close();
    } catch (error) {
      stopErrors.push(error);
    }
    await this.closeWriter().catch((error: unknown) => stopErrors.push(error));
    if (hasPrimaryError && stopErrors.length > 0) {
      throw new AggregateError([primaryError, ...stopErrors], 'Source worker run and shutdown both failed');
    }
    if (hasPrimaryError) throw primaryError;
    if (stopErrors.length > 0) throw new AggregateError(stopErrors, 'Could not stop source worker tasks');
  }

  private stopConnector(): Promise<void> {
    if (!this.startConnector) return Promise.resolve();
    return this.connectorLifecycle.stop(() => this.connector.stop());
  }

  private closeWriter(): Promise<void> {
    this.writerCloseOperation ??= Promise.resolve().then(() => this.writer.close?.());
    return this.writerCloseOperation;
  }

  private async consumeTaskSignals(
    task: SourceTask,
    signalChannel: NonNullable<SourceTaskContext['signalChannel']>,
    signal: AbortSignal,
  ): Promise<void> {
    while (!signal.aborted && signalChannel.isOpen) {
      const next = await signalChannel.next(signal);
      if (next === null || signal.aborted) return;
      try {
        await task.handleSignal?.(next, parseStandardSignalCommand(next) ?? undefined);
      } catch (error) {
        if (!signal.aborted) warnIgnoredSignal(next, error);
      }
    }
  }

  private async pollTask(task: SourceTask, signal: AbortSignal, taskId: number): Promise<void> {
    let pendingRecords: readonly SourceRecord[] = Object.freeze([]);
    let nextRecord = 0;
    const outputRecordsForPolledBatch = new Set<SourceRecord>();
    let pendingCommits: SourceRecordCommit[] = [];
    while (!signal.aborted) {
      await this.pauseGate.wait(signal);
      if (signal.aborted) return;
      if (nextRecord === pendingRecords.length) {
        pendingRecords = Object.freeze([]);
        nextRecord = 0;
        outputRecordsForPolledBatch.clear();
        pendingCommits = [];
        const polledRecords = await this.poll(task);
        if (signal.aborted) return;
        await this.pauseGate.wait(signal);
        if (signal.aborted) return;
        if (polledRecords === null || polledRecords.length === 0) {
          await this.offsets.commitIfDue?.();
          if (task.isFinished?.() === true) return;
          await wait(this.idlePollIntervalMs, signal);
          continue;
        }
        const polledRecordIdentities = new Set(polledRecords);
        if (polledRecordIdentities.size !== polledRecords.length) {
          throw new ConnectDataError('Source task returned the same record more than once in a batch');
        }
        pendingRecords = Object.freeze([...polledRecords]);
      }
      const records = pendingRecords.slice(nextRecord, nextRecord + this.maxBatchSize);
      nextRecord += records.length;
      const hasPendingRecords = nextRecord < pendingRecords.length;
      const outputBySource = new Map<SourceRecord, SourceRecord>();
      const sourceByOutput = new Map<SourceRecord, SourceRecord>();
      for (const record of records) {
        const adjustedRecord = this.schemaNameAdjuster.adjust(record);
        let output: SourceRecord | null;
        try {
          output = this.transformations === undefined
            ? adjustedRecord
            : await this.retryRecordOperation(signal, () => this.transformations!.applyAsync(adjustedRecord));
        } catch (error) {
          if (!await this.handleRecordFailure(taskId, record, error, 'TRANSFORMATION', signal)) throw error;
          continue;
        }
        if (output === null) continue;
        if (sourceByOutput.has(output) || outputRecordsForPolledBatch.has(output)) {
          throw new ConnectDataError('Source transformations returned the same output record more than once in a batch');
        }
        outputRecordsForPolledBatch.add(output);
        this.origins.set(output, { record, taskId });
        outputBySource.set(record, output);
        sourceByOutput.set(output, record);
      }
      const outputRecords = [...sourceByOutput.keys()];
      let writerFailure: SourceRecordWriterError | null = null;
      let written: void | readonly SourceRecordCommit[] | undefined;
      if (outputRecords.length > 0) {
        try {
          written = await this.writer.writeBatch(Object.freeze(outputRecords));
        } catch (error) {
          if (!(error instanceof SourceRecordWriterError)) throw error;
          writerFailure = error;
          written = error.commits;
        }
      }
      const commits: readonly SourceRecordCommit[] = written ?? outputRecords.map((record): SourceRecordCommit => ({ record }));
      const committedRecords = new Set<SourceRecord>();
      const commitByRecord = new Map<SourceRecord, SourceRecordCommit>();
      for (const commit of commits) {
        const sourceRecord = sourceByOutput.get(commit.record);
        if (sourceRecord === undefined) {
          throw new ConnectDataError('Source record writer returned a record outside the current batch');
        }
        if (committedRecords.has(sourceRecord)) {
          throw new ConnectDataError('Source record writer returned a duplicate record commit');
        }
        committedRecords.add(sourceRecord);
        commitByRecord.set(sourceRecord, {
          record: sourceRecord,
          ...(commit.sourceOffset === undefined ? {} : { sourceOffset: commit.sourceOffset }),
        });
      }

      const topics = [...new Set(records
        .filter((record) => committedRecords.has(record))
        .flatMap((record) => {
          const topic = outputBySource.get(record)?.topic;
          return topic === null || topic === undefined ? [] : [topic];
        }))];
      if (topics.length > 0) this.onTopicsUsed?.(Object.freeze(topics), taskId);

      const interruptedWrite = writerFailure !== null ||
        (signal.aborted && (committedRecords.size !== outputRecords.length || hasPendingRecords));
      if (!interruptedWrite && committedRecords.size !== outputRecords.length) {
        throw new ConnectDataError(`Source record writer acknowledged ${committedRecords.size} of ${outputRecords.length} records`);
      }

      let recordsToCommit: readonly SourceRecord[] = records;
      if (interruptedWrite) {
        const blockedPartitions = new Set<string>();
        const safePrefix: SourceRecord[] = [];
        for (const record of records) {
          const partition = canonicalSourcePartition(record.sourcePartition);
          if (blockedPartitions.has(partition)) continue;
          if (outputBySource.has(record) && !committedRecords.has(record)) {
            blockedPartitions.add(partition);
            continue;
          }
          safePrefix.push(record);
        }
        recordsToCommit = safePrefix;
      }

      const orderedCommits = recordsToCommit.map((record): SourceRecordCommit => commitByRecord.get(record) ?? { record });
      try {
        for (const record of recordsToCommit) {
          await task.commitRecord?.(record);
        }
        for (const commit of orderedCommits) pendingCommits.push(commit);
        if (interruptedWrite) {
          const processed = new Set(pendingCommits.map(({ record }) => record));
          const unprocessed = [...records, ...pendingRecords.slice(nextRecord)].filter((record) => !processed.has(record));
          const firstUnprocessed = new Map<string, SourceRecord>();
          for (const record of unprocessed) {
            const partition = canonicalSourcePartition(record.sourcePartition);
            if (!firstUnprocessed.has(partition)) firstUnprocessed.set(partition, record);
          }
          const blocked = new Set<string>();
          pendingCommits = pendingCommits.filter(({ record }) => {
            const partition = canonicalSourcePartition(record.sourcePartition);
            if (blocked.has(partition)) return false;
            const next = firstUnprocessed.get(partition);
            // Several records can share one source position, such as a delete and its tombstone.
            if (next !== undefined && isDeepStrictEqual(record.sourceOffset, next.sourceOffset)) {
              blocked.add(partition);
              return false;
            }
            return true;
          });
        }
        if ((interruptedWrite || !hasPendingRecords) && pendingCommits.length > 0) {
          const offsets = pendingCommits.map((commit) => ({
            partition: commit.record.sourcePartition,
            offset: commit.sourceOffset ?? commit.record.sourceOffset,
          }));
          if (task.commitOffsets === undefined) await this.offsets.commitBatch(offsets);
          else await task.commitOffsets(offsets);
        }
        if (!interruptedWrite && !hasPendingRecords) await task.commit?.();
      } catch (commitError) {
        if (writerFailure !== null) {
          throw new AggregateError([writerFailure.originalError, commitError], 'Sink write and partial source commit both failed');
        }
        throw commitError;
      }
      if (writerFailure !== null) throw writerFailure.originalError;
    }
  }

  private async poll(task: SourceTask): Promise<readonly SourceRecord[] | null> {
    try {
      return await task.poll();
    } catch (error) {
      if (error instanceof RetriableConnectError) return null;
      throw error;
    }
  }

  private async convert<T>(
    output: SourceRecord,
    stage: ConnectConversionStage,
    operation: () => Promise<T> | T,
    signal: AbortSignal,
  ): Promise<{ readonly value: T } | undefined> {
    try {
      return { value: await this.retryRecordOperation(signal, operation) };
    } catch (error) {
      const origin = this.origins.get(output);
      if (!await this.handleRecordFailure(origin?.taskId ?? 0, origin?.record ?? output, error, stage, signal)) throw error;
      return undefined;
    }
  }

  private async retryRecordOperation<T>(signal: AbortSignal, operation: () => Promise<T> | T): Promise<T> {
    const startedAt = Date.now();
    const timeout = this.errorHandling.retryTimeoutMs;
    const deadline = timeout < 0 ? Number.POSITIVE_INFINITY : startedAt + timeout;
    let attempt = 0;
    while (true) {
      try {
        return await operation();
      } catch (error) {
        const now = Date.now();
        if (!(error instanceof RetriableConnectError) || timeout === 0 || now >= deadline) throw error;
        if (signal.aborted) throw signal.reason;
        const delay = this.errorHandling.retryUsesConnectBackoff
          ? connectRetryBackoff(attempt++, this.errorHandling.retryMaxDelayMs)
          : this.errorHandling.retryDelayMs;
        await wait(Math.min(delay, Math.max(0, deadline - now)), signal);
        if (signal.aborted) throw signal.reason;
      }
    }
  }

  private async handleRecordFailure(
    taskId: number,
    record: SourceRecord,
    error: unknown,
    stage: ConnectConversionStage | 'TRANSFORMATION',
    signal: AbortSignal,
  ): Promise<boolean> {
    if (signal.aborted && Object.is(error, signal.reason)) return false;
    if (this.errorHandling.logEnabled || this.errorHandling.deadLetterQueueTopic !== undefined) {
      const deadLetterQueue = this.errorHandling.deadLetterQueueTopic === undefined
        ? undefined
        : Object.freeze({
          topic: this.errorHandling.deadLetterQueueTopic,
          replicationFactor: this.errorHandling.deadLetterQueueReplicationFactor,
          contextHeaders: this.errorHandling.deadLetterQueueContextHeaders,
        });
      await this.errorReporter!.report(Object.freeze({
        ...(typeof this.config['name'] === 'string' ? { connectorName: this.config['name'] } : {}),
        taskId,
        record,
        error,
        stage,
        log: this.errorHandling.logEnabled,
        includeRecordInLog: this.errorHandling.logIncludeRecord,
        ...(deadLetterQueue === undefined ? {} : { deadLetterQueue }),
      }));
    }
    return !signal.aborted && this.errorHandling.tolerance === 'all' && error instanceof Error;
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

function positiveIntegerConfig(value: string | undefined, name: string, defaultValue: number, maximum: number): number {
  if (value === undefined) return defaultValue;
  const normalized = value.trim();
  if (!/^\+?\d+$/.test(normalized)) throw new ConnectDataError(`${name} must be a positive integer`);
  const parsed = BigInt(normalized);
  if (parsed < 1n || parsed > BigInt(maximum)) {
    throw new ConnectDataError(`${name} must be between 1 and ${maximum}`);
  }
  return Number(parsed);
}

function pollIntervalConfig(value: string | undefined): number {
  if (value === undefined) return Number(DEFAULT_POLL_INTERVAL_MS);
  const normalized = value.trim();
  if (!/^\+?\d+$/.test(normalized)) throw new ConnectDataError('poll.interval.ms must be a non-negative integer');
  const parsed = BigInt(normalized);
  if (parsed > MAX_LONG_VALUE) {
    throw new ConnectDataError('poll.interval.ms must be a non-negative long integer');
  }
  return Number(parsed > MAX_POLL_INTERVAL_MS ? MAX_POLL_INTERVAL_MS : parsed);
}

export function isSourceRecordWriterError(error: unknown): error is SourceRecordWriterError {
  return error instanceof SourceRecordWriterError;
}
