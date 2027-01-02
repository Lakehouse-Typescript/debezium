/// <reference lib="esnext.disposable" preserve="true" />
import { ConnectDataError } from '../connect/data.js';
import type { ConnectorConfig, SourceConnector, SourceConnectorContext, SourceTask, SourceTaskContext } from '../connect/connector.js';
import type { SourceOffset } from '../connect/connector.js';
import type { SourceOffsetEntry } from '../connect/offset-store.js';
import { SourceRecord } from '../connect/record.js';
import type { ChangeEventBatchMetadata, ChangeEventSink } from '../core/sink.js';
import type { ChangeRecord, JsonObject } from '../core/types.js';
import type { DebeziumSignal, StandardSignalCommand } from '../connect/signals.js';
import { FileOffsetStore, type OffsetStore } from '../core/offset-store.js';
import { PostgresConnector } from './connector.js';
import type { PostgresConnectorLogger } from './logging.js';
import { normalizePostgresOptions, type PostgresConnectorOptions } from './config.js';
import { PostgresConnectRecordBuilder } from './connect-record.js';
import { ConnectPostgresOffsetStore } from './connect-offset-store.js';
import { ColumnMappers } from '../relational/column-mappers.js';
import { CustomConverterFactoryRegistry, CustomConverterRegistry } from '../relational/custom-converters.js';
import { DEBEZIUM_VERSION } from '../core/version.js';

export class PostgresSourceConnector implements SourceConnector {
  readonly options: ReturnType<typeof normalizePostgresOptions>;
  private readonly records: PostgresSourceRecordQueue;
  private readonly postgres: PostgresConnector;
  private customConverters: CustomConverterRegistry;
  private columnMappers: ColumnMappers;
  private readonly explicitColumnMappers: ColumnMappers | undefined;
  private readonly customConverterFactoryRegistry: CustomConverterFactoryRegistry;
  private readonly connectOffsets: ConnectPostgresOffsetStore | undefined;
  private task: PostgresSourceTask | null = null;
  private started = false;

  constructor(
    options: PostgresConnectorOptions,
    offsetStore: OffsetStore,
    private readonly logger?: PostgresConnectorLogger,
  ) {
    this.options = normalizePostgresOptions(options);
    this.connectOffsets = offsetStore instanceof ConnectPostgresOffsetStore ? offsetStore : undefined;
    this.customConverters = new CustomConverterRegistry(options.customConverters ?? []);
    this.explicitColumnMappers = options.columnMappers;
    this.columnMappers = options.columnMappers ?? new ColumnMappers();
    this.customConverterFactoryRegistry = options.customConverterFactoryRegistry ?? new CustomConverterFactoryRegistry();
    this.records = new PostgresSourceRecordQueue(this.options);
    this.postgres = new PostgresConnector({
      ...options,
      snapshotter: this.options.snapshotter,
      topicNamingStrategy: this.options.topicNamingStrategy,
    }, offsetStore, this.records);
  }

  static async open(
    options: PostgresConnectorOptions,
    checkpointPath: string,
    logger?: PostgresConnectorLogger,
  ): Promise<PostgresSourceConnector> {
    const offsetStore = await FileOffsetStore.open(checkpointPath);
    try {
      return new PostgresSourceConnector(options, offsetStore, logger);
    } catch (error) {
      await offsetStore.close();
      throw error;
    }
  }

  version(): string {
    return DEBEZIUM_VERSION;
  }

  taskFactory(): { create(): SourceTask } {
    return {
      create: () => {
        if (this.task !== null) throw new ConnectDataError('PostgreSQL source connector creates one task');
        this.task = new PostgresSourceTask(this.postgres, this.records, this.logger, this.connectOffsets);
        return this.task;
      },
    };
  }

  async start(config: ConnectorConfig, _context: SourceConnectorContext): Promise<void> {
    if (this.started) throw new ConnectDataError('PostgreSQL source connector can only start once');
    this.started = true;
    const configured = await this.customConverterFactoryRegistry.createFromConfig(config);
    this.customConverters = new CustomConverterRegistry([
      ...this.customConverters.instances(),
      ...configured.instances(),
    ]);
    this.columnMappers = this.explicitColumnMappers ?? ColumnMappers.create(config);
    this.records.configureRelationalConversions(this.customConverters, this.columnMappers);
  }

  taskConfigs(maxTasks: number): readonly ConnectorConfig[] {
    if (!Number.isSafeInteger(maxTasks) || maxTasks < 1) {
      throw new ConnectDataError('maxTasks must be a positive safe integer');
    }
    return Object.freeze([Object.freeze({})]);
  }

  async stop(): Promise<void> {
    await this.postgres.close();
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.stop();
  }
}

class PostgresSourceTask implements SourceTask {
  private context: SourceTaskContext | null = null;
  private runOperation: Promise<void> | null = null;
  private finished = false;
  private started = false;
  readonly commitOffsets?: (entries: readonly SourceOffsetEntry[]) => void;

  constructor(
    private readonly connector: PostgresConnector,
    private readonly records: PostgresSourceRecordQueue,
    private readonly logger: PostgresConnectorLogger | undefined,
    offsets: ConnectPostgresOffsetStore | undefined,
  ) {
    if (offsets !== undefined) this.commitOffsets = (entries) => offsets.stage(entries);
  }

  async start(_config: ConnectorConfig, context: SourceTaskContext): Promise<void> {
    if (this.started) throw new ConnectDataError('PostgreSQL source task can only start once');
    this.started = true;
    this.context = context;
    const sourceOffset = await context.offsets.getOffset({ server: this.connector.options.topicPrefix });
    this.runOperation = this.connector.run({
      signal: context.signal,
      ...(sourceOffset === null ? {} : { sourceOffset }),
      ...(this.logger === undefined ? {} : { logger: this.logger }),
    }).then(
      () => {
        this.finished = true;
        this.records.finish();
      },
      (error: unknown) => {
        this.finished = true;
        this.records.failPending(error);
        context.raiseError(asError(error));
      },
    );
  }

  handleSignal(signal: DebeziumSignal, command?: StandardSignalCommand): Promise<void> {
    return this.connector.handleSignal(signal, command);
  }

  poll(): Promise<readonly SourceRecord[] | null> {
    if (this.context === null) throw new ConnectDataError('PostgreSQL source task has not started');
    return this.records.takeBatch(this.context.signal);
  }

  isFinished(): boolean {
    return this.finished;
  }

  commitRecord(record: SourceRecord): void {
    this.records.markProcessed(record);
  }

  commit(): void {
    this.records.commitActiveBatch();
  }

  async stop(): Promise<void> {
    this.records.abort(this.context?.signal.reason ?? new Error('PostgreSQL source task stopped'));
    await this.connector.close();
    await this.runOperation;
    this.finished = true;
  }
}

interface PendingRecordBatch {
  readonly records: readonly SourceRecord[];
  readonly remaining: Set<SourceRecord>;
  readonly resolve: () => void;
  readonly reject: (error: unknown) => void;
  settled: boolean;
}

class PostgresSourceRecordQueue implements ChangeEventSink<JsonObject> {
  readonly checkpointIdentity: string;
  private connectRecordBuilder: PostgresConnectRecordBuilder;
  private readonly pending: PendingRecordBatch[] = [];
  private readonly readers = new Set<() => void>();
  private active: PendingRecordBatch | null = null;
  private closed = false;
  private finished = false;

  constructor(private readonly options: ReturnType<typeof normalizePostgresOptions>) {
    this.checkpointIdentity = `source-record-queue:${options.topicPrefix}`;
    this.connectRecordBuilder = new PostgresConnectRecordBuilder(options);
  }

  configureRelationalConversions(customConverters: CustomConverterRegistry, columnMappers: ColumnMappers): void {
    if (this.pending.length > 0 || this.active !== null) {
      throw new ConnectDataError('PostgreSQL relational converters must be configured before capture starts');
    }
    this.connectRecordBuilder = new PostgresConnectRecordBuilder(this.options, customConverters, columnMappers);
  }

  async writeBatch(
    records: readonly ChangeRecord[],
    metadata?: ChangeEventBatchMetadata,
  ): Promise<void> {
    if (this.closed) throw new ConnectDataError('PostgreSQL source record queue is closed');
    if (records.length === 0) return;
    if (metadata?.sourceOffsets !== undefined && metadata.sourceOffsets.length !== records.length) {
      throw new ConnectDataError('PostgreSQL source offsets must match the number of records');
    }
    const sourceRecords = Object.freeze(records.map((record, index) => this.toSourceRecord(
      record, metadata?.sourceOffsets?.[index] ?? metadata?.sourceOffset,
    )));
    let resolve!: () => void;
    let reject!: (error: unknown) => void;
    const written = new Promise<void>((resolvePromise, rejectPromise) => {
      resolve = resolvePromise;
      reject = rejectPromise;
    });
    this.pending.push({ records: sourceRecords, remaining: new Set(sourceRecords), resolve, reject, settled: false });
    this.wakeReaders();
    await written;
  }

  async takeBatch(signal: AbortSignal): Promise<readonly SourceRecord[] | null> {
    if (this.active !== null) throw new ConnectDataError('PostgreSQL source task polled before committing its previous batch');
    while (this.pending.length === 0 && !this.finished && !this.closed) {
      if (signal.aborted) throw signal.reason;
      await this.waitForBatch(signal);
    }
    if (signal.aborted) throw signal.reason;
    const batch = this.pending.shift();
    if (batch === undefined) return null;
    this.active = batch;
    return batch.records;
  }

  markProcessed(record: SourceRecord): void {
    const batch = this.active;
    if (batch === null) {
      throw new ConnectDataError('PostgreSQL source task received a commit for a record outside the active batch');
    }
    if (batch.remaining.delete(record)) return;
    if (batch.records.includes(record)) throw new ConnectDataError('PostgreSQL source task record was committed more than once');
    throw new ConnectDataError('PostgreSQL source task received a commit for a record outside the active batch');
  }

  commitActiveBatch(): void {
    const batch = this.active;
    if (batch === null) throw new ConnectDataError('PostgreSQL source task has no active record batch to commit');
    if (batch.remaining.size !== 0) {
      throw new ConnectDataError(`PostgreSQL source task committed ${batch.records.length - batch.remaining.size} of ${batch.records.length} records`);
    }
    this.active = null;
    this.settle(batch, null);
  }

  finish(): void {
    this.finished = true;
    this.wakeReaders();
  }

  failPending(error: unknown): void {
    this.finished = true;
    for (const batch of this.pending.splice(0)) this.settle(batch, error);
    this.wakeReaders();
  }

  abort(error: unknown): void {
    if (this.closed) return;
    this.closed = true;
    this.finished = true;
    if (this.active !== null) {
      this.settle(this.active, error);
      this.active = null;
    }
    for (const batch of this.pending.splice(0)) this.settle(batch, error);
    this.wakeReaders();
  }

  async close(): Promise<void> {
    this.abort(new ConnectDataError('PostgreSQL source record queue closed'));
  }

  private toSourceRecord(record: ChangeRecord, offset?: Readonly<Record<string, unknown>>): SourceRecord {
    const value = record.value;
    const source = isRecord(value) && isRecord(value.source) ? value.source : null;
    const snapshot = source?.snapshot === true;
    const incrementalSnapshot = source?.snapshot === 'incremental';
    const sourceOffset = connectSourceOffset(
      offset ?? inferredOffset(source),
      source,
      value,
      incrementalSnapshot ? 'incremental' : snapshot,
    );
    const headers = Object.entries(record.headers ?? {}).map(([key, headerValue]) => ({ key, value: headerValue }));
    const timestampValue = isRecord(value) && typeof value.ts_ms === 'number'
      ? value.ts_ms
      : source?.ts_ms;
    const timestamp = typeof timestampValue === 'number' && Number.isSafeInteger(timestampValue)
      ? timestampValue
      : null;

    return this.connectRecordBuilder.build(record, sourceOffset, timestamp, headers);
  }

  private waitForBatch(signal: AbortSignal): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      const finish = (): void => {
        this.readers.delete(onWake);
        signal.removeEventListener('abort', onAbort);
      };
      const onWake = (): void => {
        finish();
        resolve();
      };
      const onAbort = (): void => {
        finish();
        reject(signal.reason);
      };
      this.readers.add(onWake);
      signal.addEventListener('abort', onAbort, { once: true });
      if (this.pending.length > 0 || this.finished || this.closed) onWake();
    });
  }

  private wakeReaders(): void {
    for (const wake of [...this.readers]) wake();
  }

  private settle(batch: PendingRecordBatch, error: unknown | null): void {
    if (batch.settled) return;
    batch.settled = true;
    if (error === null) batch.resolve();
    else batch.reject(error);
  }
}

function inferredOffset(
  source: Readonly<Record<string, unknown>> | null,
): SourceOffset {
  if (source === null) return Object.freeze({ snapshot: 'false' });
  const lsn = source.lsn;
  return Object.freeze({
    ...(lsn === undefined ? {} : { lsn, lsn_proc: lsn, lsn_commit: lsn }),
    ...(source.txId === undefined ? {} : { txId: source.txId }),
    ...(source.xmin === undefined ? {} : { xmin: source.xmin }),
    ...(source.ts_us === undefined ? {} : { ts_usec: source.ts_us }),
    snapshot: source.snapshot === 'incremental' ? 'incremental' : source.snapshot === true ? 'true' : 'false',
    ...(source.snapshot === true ? { last_snapshot_record: false, snapshot_completed: false } : {}),
  });
}

function connectSourceOffset(
  sourceOffset: SourceOffset,
  source: Readonly<Record<string, unknown>> | null,
  value: unknown,
  snapshot: boolean | 'incremental',
): SourceOffset {
  const result: Record<string, unknown> = { ...sourceOffset };
  const lsn = result['lsn'];
  if (lsn !== undefined) {
    result['lsn_proc'] ??= lsn;
    result['lsn_commit'] ??= lsn;
  }
  if (source !== null) {
    if (source.txId !== undefined && source.txId !== null) result['txId'] = source.txId;
    if (source.xmin !== undefined && source.xmin !== null) result['xmin'] = source.xmin;
    if (source.ts_us !== undefined) result['ts_usec'] = source.ts_us;
  }
  result['snapshot'] = snapshot === 'incremental' ? 'incremental' : snapshot ? 'true' : 'false';
  if (snapshot === true) {
    result['last_snapshot_record'] ??= false;
    result['snapshot_completed'] ??= false;
  }
  if (isRecord(value) && typeof value['op'] === 'string') {
    const messageType = operationName(value['op']);
    if (messageType !== null) result['messageType'] = messageType;
  }
  return Object.freeze(result);
}

function operationName(operation: string): string | null {
  switch (operation.toLowerCase()) {
    case 'r': return 'READ';
    case 'c': return 'CREATE';
    case 'u': return 'UPDATE';
    case 'd': return 'DELETE';
    case 't': return 'TRUNCATE';
    case 'm': return 'MESSAGE';
    default: return null;
  }
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function asError(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error), { cause: error });
}
