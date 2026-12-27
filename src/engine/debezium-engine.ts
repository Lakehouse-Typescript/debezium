import { availableParallelism } from 'node:os';
import { ConnectDataError } from '../connect/data.js';
import { ConnectorRegistry } from '../connect/connector-registry.js';
import { createBuiltInConnectorRegistry } from '../connect/builtin-connector-registry.js';
import type { ConnectorConfig, SourceConnector, SourceOffset } from '../connect/connector.js';
import type { SourceOffsetStore } from '../connect/offset-store.js';
import type { ConverterRegistry } from '../connect/converter-registry.js';
import type { SourceRecord } from '../connect/record.js';
import type { DebeziumSignal } from '../connect/signals.js';
import {
  SourceRecordWriterError,
  SourceWorker,
  type SourceRecordCommit,
  type SourceWorkerOptions,
  type SourceWorkerRunOptions,
} from '../connect/source-worker.js';
import type { TransformationChain } from '../connect/transforms.js';
import { createEngineRecordFormatter, type EngineFormatSelection, type EngineRecordFormatter } from './record-format.js';
import {
  EngineOffsetCommitStore,
  resolveOffsetCommitPolicy,
  type OffsetCommitPolicy,
} from './offset-commit-policy.js';
import { offsetStoreFromConfig } from './configured-offset-store.js';

export interface RecordCommitter<R> {
  markProcessed(record: R, sourceOffsets?: Offsets | Readonly<Record<string, unknown>>): void;
  markBatchFinished(): void;
  buildOffsets(): Offsets;
}

export interface ChangeConsumer<R> {
  handleBatch(records: readonly R[], committer: RecordCommitter<R>): void | Promise<void>;
  supportsTombstoneEvents?(): boolean;
}

export type CompletionCallback = (
  success: boolean,
  message: string,
  error: unknown | null,
) => void | Promise<void>;

export interface EngineConnectorCallback {
  connectorStarted?(): void | Promise<void>;
  connectorStopped?(): void | Promise<void>;
  taskStarted?(taskId: number): void | Promise<void>;
  taskStopped?(taskId: number): void | Promise<void>;
  pollingStarted?(): void | Promise<void>;
  pollingStopped?(): void | Promise<void>;
}

export interface EngineShutdownContext<R> {
  configuration(key: string): string | undefined;
  record(): R;
}

export type EngineShutdownStrategy<R> = (context: EngineShutdownContext<R>) => boolean;

export interface EngineShutdown<R> {
  readonly before?: EngineShutdownStrategy<R> | null;
  readonly after?: EngineShutdownStrategy<R> | null;
}

export interface EngineSignaler {
  signal(signal: DebeziumSignal): void;
}

export interface DebeziumEngineOptions<R> {
  readonly connector: SourceConnector;
  readonly config: ConnectorConfig;
  /** Stays open when the engine stops. Without it, the engine uses the `offset.storage` properties, or else memory. */
  readonly offsets?: SourceOffsetStore;
  readonly consumer: ChangeConsumer<R>;
  readonly formatRecord?: (record: SourceRecord) => R | null | Promise<R | null>;
  readonly format?: EngineFormatSelection;
  readonly converterRegistry?: ConverterRegistry;
  readonly transformations?: TransformationChain<SourceRecord>;
  readonly maxTasks?: number;
  readonly idlePollIntervalMs?: number;
  readonly onCompletion?: CompletionCallback;
  readonly connectorCallback?: EngineConnectorCallback;
  readonly shutdown?: EngineShutdown<R>;
  readonly offsetCommitPolicy?: OffsetCommitPolicy;
}

export type DebeziumEngineRunOptions = SourceWorkerRunOptions;

export class Offsets {
  private readonly values: Record<string, unknown> = Object.create(null) as Record<string, unknown>;

  set(key: string, value: unknown): void {
    if (key.length === 0) throw new ConnectDataError('Offset keys must be non-empty strings');
    this.values[key] = value;
  }

  toRecord(): SourceOffset {
    return Object.freeze({ ...this.values });
  }
}

export class DebeziumEngine<R = SourceRecord> {
  private readonly worker: SourceWorker;
  private readonly consumer: ChangeConsumer<R>;
  private readonly recordFormatter: EngineRecordFormatter<R> | undefined;
  private readonly formatRecord: (record: SourceRecord) => R | null | Promise<R | null>;
  private readonly transformations: TransformationChain<SourceRecord> | undefined;
  private readonly onCompletion: CompletionCallback | undefined;
  private readonly configuration: ConnectorConfig;
  private readonly shutdownPolicy: EngineShutdown<R> | undefined;
  private readonly offsetStore: EngineOffsetCommitStore;
  private readonly ownOffsets: SourceOffsetStore | null;
  private readonly signaler: EngineSignaler;
  private readonly recordProcessingThreads: number;
  private readonly recordProcessingOrder: RecordProcessingOrder;
  private readonly recordHandler: EngineRecordHandler<R> | undefined;
  private runOperation: Promise<void> | null = null;
  private closeOperation: Promise<void> | null = null;
  private shutdownRequested = false;

  constructor(options: DebeziumEngineOptions<R>, recordHandler?: EngineRecordHandler<R>) {
    if (options.formatRecord !== undefined && options.format !== undefined) {
      throw new ConnectDataError('Choose either a custom Engine record formatter or a named Engine format');
    }
    this.consumer = options.consumer;
    this.recordFormatter = options.format === undefined
      ? undefined
      : createEngineRecordFormatter<R>(options.format, options.config, options.converterRegistry);
    this.formatRecord = options.formatRecord ?? (this.recordFormatter === undefined
      ? (record) => record as R
      : (record) => this.recordFormatter!.format(record));
    this.transformations = options.transformations;
    this.recordProcessingThreads = configuredRecordProcessingThreads(options.config['record.processing.threads']);
    this.recordProcessingOrder = configuredRecordProcessingOrder(
      options.config['record.processing.order'], recordHandler !== undefined,
    );
    this.recordHandler = recordHandler;
    this.onCompletion = options.onCompletion;
    this.configuration = options.config;
    this.shutdownPolicy = options.shutdown;
    this.ownOffsets = options.offsets === undefined ? offsetStoreFromConfig(options.config) : null;
    this.offsetStore = new EngineOffsetCommitStore(
      options.offsets ?? this.ownOffsets!,
      resolveOffsetCommitPolicy(options.config, options.offsetCommitPolicy),
    );
    const connectorCallback = options.connectorCallback;
    const workerOptions: SourceWorkerOptions = {
      connector: options.connector,
      config: options.config,
      offsets: this.offsetStore,
      writer: { writeBatch: (records) => this.handleBatch(records) },
      ...(options.maxTasks === undefined ? {} : { maxTasks: options.maxTasks }),
      ...(options.idlePollIntervalMs === undefined ? {} : { idlePollIntervalMs: options.idlePollIntervalMs }),
      ...(connectorCallback?.connectorStarted === undefined ? {} : { onConnectorStarted: () => connectorCallback.connectorStarted!() }),
      ...(connectorCallback?.connectorStopped === undefined ? {} : { onConnectorStopped: () => connectorCallback.connectorStopped!() }),
      ...(connectorCallback?.taskStarted === undefined ? {} : { onTaskStarted: (taskId: number) => connectorCallback.taskStarted!(taskId) }),
      ...(connectorCallback?.taskStopped === undefined ? {} : { onTaskStopped: (taskId: number) => connectorCallback.taskStopped!(taskId) }),
      ...(connectorCallback?.pollingStarted === undefined ? {} : { onPollingStarted: () => connectorCallback.pollingStarted!() }),
      ...(connectorCallback?.pollingStopped === undefined ? {} : { onPollingStopped: () => connectorCallback.pollingStopped!() }),
    };
    this.worker = new SourceWorker(workerOptions);
    this.signaler = Object.freeze({ signal: (signal: DebeziumSignal) => this.worker.signalChannel.signal(signal) });
  }

  static builder<R = SourceRecord>(options: DebeziumEngineBuilderOptions<R>): DebeziumEngineBuilder<R> {
    return new DebeziumEngineBuilder(options);
  }

  run(options: DebeziumEngineRunOptions = {}): Promise<void> {
    if (this.runOperation !== null) return Promise.reject(new ConnectDataError('Debezium engine can only run once'));
    this.runOperation = this.runOnce(options);
    return this.runOperation;
  }

  /** Calls `stop()` at the end of an `await using` scope. */
  [Symbol.asyncDispose](): Promise<void> {
    return this.stop();
  }

  async stop(): Promise<void> {
    const errors: unknown[] = [];
    try {
      await this.worker.stop();
    } catch (error) {
      errors.push(error);
    }
    if (this.runOperation === null) {
      try {
        await this.closeResources();
      } catch (error) {
        errors.push(error);
      }
    }
    if (errors.length > 0) throw new AggregateError(errors, 'Could not stop Engine resources');
  }

  close(): Promise<void> {
    return this.stop();
  }

  getSignaler(): EngineSignaler {
    return this.signaler;
  }

  private async runOnce(options: DebeziumEngineRunOptions): Promise<void> {
    let runError: unknown;
    let failed = false;
    try {
      await this.worker.run(options);
    } catch (error) {
      failed = true;
      runError = error;
    }

    try {
      await this.closeResources();
    } catch (error) {
      if (failed) {
        runError = new AggregateError([runError, error], 'Engine run and resource shutdown both failed');
      } else {
        failed = true;
        runError = error;
      }
    }

    let completionError: unknown;
    let completionFailed = false;
    try {
      const message = failed ? errorMessage(runError) : 'Change event engine stopped';
      await this.onCompletion?.(!failed, message, failed ? runError : null);
    } catch (error) {
      completionFailed = true;
      completionError = error;
    }

    if (failed && completionFailed) {
      throw new AggregateError([runError, completionError], 'Engine run and completion callback both failed');
    }
    if (failed) throw runError;
    if (completionFailed) throw completionError;
  }

  private closeResources(): Promise<void> {
    this.closeOperation ??= (async () => {
      const errors: unknown[] = [];
      try {
        await this.offsetStore.close();
      } catch (error) {
        errors.push(error);
      }
      try {
        await this.ownOffsets?.close();
      } catch (error) {
        errors.push(error);
      }
      try {
        await this.transformations?.close();
      } catch (error) {
        errors.push(error);
      }
      try {
        this.recordFormatter?.close();
      } catch (error) {
        errors.push(error);
      }
      if (errors.length > 0) throw new AggregateError(errors, 'Could not close Engine resources');
    })();
    return this.closeOperation;
  }

  private async handleBatch(sourceRecords: readonly SourceRecord[]): Promise<readonly {
    record: SourceRecord;
    sourceOffset: SourceOffset;
  }[]> {
    if (this.recordHandler !== undefined && (this.recordProcessingOrder === 'UNORDERED' ||
      this.shutdownPolicy?.before != null || this.shutdownPolicy?.after != null)) {
      return this.handleRecordBatch(sourceRecords, this.recordProcessingOrder === 'UNORDERED');
    }

    const records: R[] = [];
    const sourceByRecord = new Map<R, SourceRecord>();
    const automaticallyProcessed: SourceRecord[] = [];
    const supportsTombstones = this.consumer.supportsTombstoneEvents?.() ?? true;

    const processingResults = await mapWithConcurrency(
      sourceRecords,
      this.recordProcessingThreads,
      async (sourceRecord): Promise<EngineRecordProcessingResult<R>> => {
        const transformed = this.transformations === undefined
          ? sourceRecord
          : await this.transformations.applyAsync(sourceRecord);
        if (transformed === null) return { kind: 'dropped', sourceRecord };
        const formatted = await this.formatRecord(transformed);
        if (formatted === null || (!supportsTombstones && isTombstone(formatted))) {
          return { kind: 'dropped', sourceRecord };
        }
        return { kind: 'record', sourceRecord, record: formatted };
      },
    );
    for (const result of processingResults) {
      if (result.kind === 'dropped') {
        automaticallyProcessed.push(result.sourceRecord);
        continue;
      }
      const { record, sourceRecord } = result;
      if (sourceByRecord.has(record)) {
        throw new ConnectDataError('Engine record formatter must return a distinct object for each source record');
      }
      records.push(record);
      sourceByRecord.set(record, sourceRecord);
    }

    const commits = new Map<SourceRecord, SourceOffset>();
    for (const sourceRecord of automaticallyProcessed) commits.set(sourceRecord, sourceRecord.sourceOffset);
    if (records.length > 0) {
      const stopIndex = records.findIndex((record) => this.evaluateShutdown(this.shutdownPolicy?.before, record));
      const delivered = stopIndex < 0 ? records : records.slice(0, stopIndex);
      if (delivered.length > 0) {
        const committer = createCommitter(delivered, sourceByRecord, commits);
        try {
          await this.consumer.handleBatch(Object.freeze(delivered), committer);
          committer.finish();
        } catch (error) {
          if (commits.size === 0) throw error;
          const partialCommits: SourceRecordCommit[] = [];
          for (const sourceRecord of sourceRecords) {
            const sourceOffset = commits.get(sourceRecord);
            if (sourceOffset !== undefined) partialCommits.push({ record: sourceRecord, sourceOffset });
          }
          throw new SourceRecordWriterError(partialCommits, error);
        }
      }
      if (stopIndex >= 0) {
        this.requestShutdown();
      } else {
        for (const record of delivered) {
          if (this.evaluateShutdown(this.shutdownPolicy?.after, record)) {
            this.requestShutdown();
            break;
          }
        }
      }
    }

    return sourceRecords
      .filter((record) => commits.has(record))
      .map((record) => ({ record, sourceOffset: commits.get(record)! }));
  }

  private async handleRecordBatch(sourceRecords: readonly SourceRecord[], unordered: boolean): Promise<readonly {
    record: SourceRecord;
    sourceOffset: SourceOffset;
  }[]> {
    const commits = new Map<SourceRecord, SourceOffset>();
    const formattedRecords = new Set<R>();
    const supportsTombstones = this.consumer.supportsTombstoneEvents?.() ?? true;
    try {
      const processRecord = async (sourceRecord: SourceRecord): Promise<void> => {
        if (this.shutdownRequested) return;
        const transformed = this.transformations === undefined
          ? sourceRecord
          : await this.transformations.applyAsync(sourceRecord);
        if (this.shutdownRequested) return;
        if (transformed === null) {
          commits.set(sourceRecord, sourceRecord.sourceOffset);
          return;
        }
        const record = await this.formatRecord(transformed);
        if (this.shutdownRequested) return;
        if (record === null || (!supportsTombstones && isTombstone(record))) {
          commits.set(sourceRecord, sourceRecord.sourceOffset);
          return;
        }
        if (formattedRecords.has(record)) {
          throw new ConnectDataError('Engine record formatter must return a distinct object for each source record');
        }
        formattedRecords.add(record);
        if (this.evaluateShutdown(this.shutdownPolicy?.before, record)) {
          this.requestShutdown();
          return;
        }
        await this.recordHandler!(record);
        commits.set(sourceRecord, sourceRecord.sourceOffset);
        if (this.evaluateShutdown(this.shutdownPolicy?.after, record)) this.requestShutdown();
      };
      if (unordered) {
        await mapWithConcurrency(sourceRecords, this.recordProcessingThreads, processRecord);
      } else {
        for (const record of sourceRecords) await processRecord(record);
      }
    } catch (error) {
      const partialCommits = sourceRecords.flatMap((record): { record: SourceRecord; sourceOffset: SourceOffset }[] => {
        const sourceOffset = commits.get(record);
        return sourceOffset === undefined ? [] : [{ record, sourceOffset }];
      });
      if (partialCommits.length === 0) throw error;
      throw new SourceRecordWriterError(partialCommits, error);
    }
    return Object.freeze(sourceRecords.flatMap((record): { record: SourceRecord; sourceOffset: SourceOffset }[] => {
      const sourceOffset = commits.get(record);
      return sourceOffset === undefined ? [] : [{ record, sourceOffset }];
    }));
  }

  private evaluateShutdown(strategy: EngineShutdownStrategy<R> | null | undefined, record: R): boolean {
    if (strategy === undefined || strategy === null) return false;
    const context: EngineShutdownContext<R> = Object.freeze({
      configuration: (key: string) => {
        const value = this.configuration[key];
        return value === undefined || value === null ? undefined : String(value);
      },
      record: () => record,
    });
    return strategy(context);
  }

  private requestShutdown(): void {
    if (this.shutdownRequested) return;
    this.shutdownRequested = true;
    void this.worker.stop().catch(() => undefined);
  }
}

interface DebeziumEngineBuilderBaseOptions<R> {
  readonly config?: ConnectorConfig;
  readonly registry?: ConnectorRegistry;
  readonly offsets?: SourceOffsetStore;
  readonly formatRecord?: (record: SourceRecord) => R | null | Promise<R | null>;
  readonly format?: EngineFormatSelection;
  readonly converterRegistry?: ConverterRegistry;
  readonly transformations?: TransformationChain<SourceRecord>;
  readonly maxTasks?: number;
  readonly idlePollIntervalMs?: number;
  readonly shutdown?: EngineShutdown<R>;
  readonly offsetCommitPolicy?: OffsetCommitPolicy;
}

export type DebeziumEngineBuilderOptions<R = SourceRecord> = DebeziumEngineBuilderBaseOptions<R> & (
  | { readonly connector: SourceConnector; readonly connectorName?: never }
  | { readonly connectorName: string; readonly connector?: never }
);

export type EngineRecordHandler<R> = (record: R) => void | Promise<void>;

/** Builds an embedded engine from a connector instance or a registered connector name. */
export class DebeziumEngineBuilder<R = SourceRecord> {
  private readonly connectorOption: SourceConnector | undefined;
  private readonly connectorName: string | undefined;
  private readonly registry: ConnectorRegistry;
  private config: ConnectorConfig;
  private offsets: SourceOffsetStore | undefined;
  private formatRecord: ((record: SourceRecord) => R | null | Promise<R | null>) | undefined;
  private format: EngineFormatSelection | undefined;
  private converterRegistry: ConverterRegistry | undefined;
  private transformations: TransformationChain<SourceRecord> | undefined;
  private maxTasks: number | undefined;
  private idlePollIntervalMs: number | undefined;
  private completionCallback: CompletionCallback | undefined;
  private connectorCallback: EngineConnectorCallback | undefined;
  private shutdownPolicy: EngineShutdown<R> | undefined;
  private offsetCommitPolicy: OffsetCommitPolicy | undefined;
  private consumer: ChangeConsumer<R> | null = null;
  private recordHandler: EngineRecordHandler<R> | undefined;
  private built = false;

  constructor(options: DebeziumEngineBuilderOptions<R>) {
    this.connectorOption = 'connector' in options ? options.connector : undefined;
    this.connectorName = 'connectorName' in options ? options.connectorName : undefined;
    this.registry = options.registry ?? createBuiltInConnectorRegistry();
    this.config = Object.freeze({ ...(options.config ?? {}) });
    this.offsets = options.offsets;
    this.formatRecord = options.formatRecord;
    this.format = options.format;
    this.converterRegistry = options.converterRegistry;
    this.transformations = options.transformations;
    this.maxTasks = options.maxTasks;
    this.idlePollIntervalMs = options.idlePollIntervalMs;
    this.shutdownPolicy = options.shutdown;
    this.offsetCommitPolicy = options.offsetCommitPolicy;
  }

  withConfig(config: ConnectorConfig): this {
    this.assertNotBuilt();
    this.config = Object.freeze({ ...config });
    return this;
  }

  withOffsetStore(offsets: SourceOffsetStore): this {
    this.assertNotBuilt();
    this.offsets = offsets;
    return this;
  }

  withRecordFormatter(formatRecord: (record: SourceRecord) => R | null | Promise<R | null>): this {
    this.assertNotBuilt();
    this.formatRecord = formatRecord;
    return this;
  }

  withFormat(format: EngineFormatSelection): this {
    this.assertNotBuilt();
    this.format = format;
    return this;
  }

  withConverterRegistry(converterRegistry: ConverterRegistry): this {
    this.assertNotBuilt();
    this.converterRegistry = converterRegistry;
    return this;
  }

  withTransformations(transformations: TransformationChain<SourceRecord>): this {
    this.assertNotBuilt();
    this.transformations = transformations;
    return this;
  }

  withMaxTasks(maxTasks: number): this {
    this.assertNotBuilt();
    this.maxTasks = maxTasks;
    return this;
  }

  withIdlePollIntervalMs(idlePollIntervalMs: number): this {
    this.assertNotBuilt();
    this.idlePollIntervalMs = idlePollIntervalMs;
    return this;
  }

  onCompletion(callback: CompletionCallback): this {
    this.assertNotBuilt();
    this.completionCallback = callback;
    return this;
  }

  onConnectorLifecycle(callback: EngineConnectorCallback): this {
    this.assertNotBuilt();
    this.connectorCallback = callback;
    return this;
  }

  withShutdown(shutdown: EngineShutdown<R>): this {
    this.assertNotBuilt();
    this.shutdownPolicy = shutdown;
    return this;
  }

  withOffsetCommitPolicy(policy: OffsetCommitPolicy): this {
    this.assertNotBuilt();
    this.offsetCommitPolicy = policy;
    return this;
  }

  notifying(consumer: ChangeConsumer<R> | EngineRecordHandler<R>): this {
    this.assertNotBuilt();
    if (typeof consumer === 'function') {
      this.recordHandler = consumer;
      this.consumer = createRecordConsumer(consumer);
    } else {
      this.recordHandler = undefined;
      this.consumer = consumer;
    }
    return this;
  }

  build(): DebeziumEngine<R> {
    this.assertNotBuilt();
    if (this.consumer === null) throw new ConnectDataError('Debezium engine requires a record notification handler');
    let connector = this.connectorOption;
    if (connector === undefined) {
      const plugin = this.registry.create(this.connectorName!, this.config);
      if (plugin.descriptor.kind !== 'source') {
        throw new ConnectDataError(`Connector ${this.connectorName!} is not a source connector`);
      }
      connector = plugin.connector as SourceConnector;
    }
    const engine = new DebeziumEngine({
      connector,
      config: this.config,
      ...(this.offsets === undefined ? {} : { offsets: this.offsets }),
      consumer: this.consumer,
      ...(this.formatRecord === undefined ? {} : { formatRecord: this.formatRecord }),
      ...(this.format === undefined ? {} : { format: this.format }),
      ...(this.converterRegistry === undefined ? {} : { converterRegistry: this.converterRegistry }),
      ...(this.transformations === undefined ? {} : { transformations: this.transformations }),
      ...(this.maxTasks === undefined ? {} : { maxTasks: this.maxTasks }),
      ...(this.idlePollIntervalMs === undefined ? {} : { idlePollIntervalMs: this.idlePollIntervalMs }),
      ...(this.completionCallback === undefined ? {} : { onCompletion: this.completionCallback }),
      ...(this.connectorCallback === undefined ? {} : { connectorCallback: this.connectorCallback }),
      ...(this.shutdownPolicy === undefined ? {} : { shutdown: this.shutdownPolicy }),
      ...(this.offsetCommitPolicy === undefined ? {} : { offsetCommitPolicy: this.offsetCommitPolicy }),
    }, this.recordHandler);
    this.built = true;
    return engine;
  }

  private assertNotBuilt(): void {
    if (this.built) throw new ConnectDataError('Debezium engine builder has already built an engine');
  }
}

function createRecordConsumer<R>(handler: EngineRecordHandler<R>): ChangeConsumer<R> {
  return {
    async handleBatch(records, committer) {
      for (const record of records) {
        await handler(record);
        committer.markProcessed(record);
      }
      committer.markBatchFinished();
    },
  };
}

interface InternalCommitter<R> extends RecordCommitter<R> {
  finish(): void;
}

function createCommitter<R>(
  records: readonly R[],
  sourceByRecord: ReadonlyMap<R, SourceRecord>,
  commits: Map<SourceRecord, SourceOffset>,
): InternalCommitter<R> {
  const processed = new Set<R>();
  let batchFinished = false;
  return {
    markProcessed(record, sourceOffsets) {
      if (batchFinished) throw new ConnectDataError('Records cannot be marked after the batch is finished');
      if (!sourceByRecord.has(record)) throw new ConnectDataError('Record does not belong to the current engine batch');
      if (processed.has(record)) throw new ConnectDataError('Engine record was marked as processed more than once');
      processed.add(record);
      const sourceRecord = sourceByRecord.get(record)!;
      commits.set(sourceRecord, Object.freeze({
        ...sourceRecord.sourceOffset,
        ...(sourceOffsets instanceof Offsets ? sourceOffsets.toRecord() : sourceOffsets ?? {}),
      }));
    },
    markBatchFinished() {
      if (batchFinished) throw new ConnectDataError('Engine batch was marked finished more than once');
      if (processed.size !== records.length) {
        throw new ConnectDataError(`Engine batch finished after processing ${processed.size} of ${records.length} records`);
      }
      batchFinished = true;
    },
    buildOffsets() {
      return new Offsets();
    },
    finish() {
      if (!batchFinished) throw new ConnectDataError('Change consumer must call markBatchFinished before returning');
    },
  };
}

function isTombstone(record: unknown): boolean {
  if (typeof record !== 'object' || record === null) return false;
  if ('value' in record && record.value === null) return true;
  if (!('sourceRecord' in record)) return false;
  const sourceRecord: unknown = record.sourceRecord;
  return typeof sourceRecord === 'object' && sourceRecord !== null &&
    'value' in sourceRecord && sourceRecord.value === null;
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

type EngineRecordProcessingResult<R> =
  | { readonly kind: 'dropped'; readonly sourceRecord: SourceRecord }
  | { readonly kind: 'record'; readonly sourceRecord: SourceRecord; readonly record: R };

type RecordProcessingOrder = 'ORDERED' | 'UNORDERED';

async function mapWithConcurrency<T, R>(
  values: readonly T[],
  concurrency: number,
  operation: (value: T, index: number) => Promise<R> | R,
): Promise<readonly R[]> {
  if (values.length === 0) return Object.freeze([]);
  const results = new Array<R>(values.length);
  let nextIndex = 0;
  let failure: { readonly error: unknown } | undefined;
  const workerCount = Math.min(concurrency, values.length);
  await Promise.all(Array.from({ length: workerCount }, async () => {
    while (failure === undefined) {
      const index = nextIndex++;
      if (index >= values.length) return;
      try {
        results[index] = await operation(values[index]!, index);
      } catch (error) {
        failure = { error };
        return;
      }
    }
  }));
  if (failure !== undefined) throw failure.error;
  return Object.freeze(results);
}

function configuredRecordProcessingThreads(value: string | undefined): number {
  if (value === undefined || value.trim().length === 0 || value.trim().toUpperCase() === 'AVAILABLE_CORES') {
    return availableParallelism();
  }
  const threads = Number(value.trim());
  if (!Number.isInteger(threads) || threads < 1 || threads > 2_147_483_647) {
    throw new ConnectDataError('record.processing.threads must be a positive integer or AVAILABLE_CORES');
  }
  return threads;
}

function configuredRecordProcessingOrder(value: string | undefined, singleRecordHandler: boolean): RecordProcessingOrder {
  if (!singleRecordHandler) return 'ORDERED';
  const order = value?.trim().toUpperCase();
  if (order === undefined || order.length === 0 || order === 'ORDERED') return 'ORDERED';
  if (order === 'UNORDERED') return 'UNORDERED';
  throw new ConnectDataError('record.processing.order must be ORDERED or UNORDERED');
}
