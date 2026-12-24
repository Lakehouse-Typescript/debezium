import { Buffer } from 'node:buffer';
import { ConnectDataError } from '../connect/data.js';
import { SourceError } from '../core/errors.js';
import type {
  ConnectorConfig,
  SourceConnector,
  SourceConnectorContext,
  SourceOffset,
  SourcePartition,
  SourceTask,
  SourceTaskContext,
} from '../connect/connector.js';
import { SourceRecord, type RecordHeader } from '../connect/record.js';
import { IncrementalSnapshotContext } from '../connect/incremental-snapshot.js';
import { decodeJavaSerializedKeyArray } from '../connect/java-object-serialization.js';
import { parseStandardSignalCommand, rejectUnreadableSignal, warnIgnoredSignal, warnSkippedSnapshot, type DebeziumSignal, type StandardSignalCommand } from '../connect/signals.js';
import type { SchemaChangeTableType } from '../connect/schema-change.js';
import {
  parseSchemaHistoryTableIdParts,
  quoteSchemaHistoryTableId,
  type SchemaHistoryRecord,
  type SchemaHistoryTableChange,
} from '../connect/schema-history.js';
import type { TransactionContext } from '../connect/transaction.js';
import type { NormalizedOracleConnectorOptions, OracleConnectorOptions } from './config.js';
import { normalizeOracleOptions } from './config.js';
import { OracleConnection, type OracleCapturedTable, type OracleLogMinerChange, type OracleSnapshotState } from './connection.js';
import {
  OracleOlrClient,
  OracleOlrDisconnectedError,
  type OracleOlrEvent,
  type OracleOlrPayload,
} from './olr-client.js';
import {
  OracleRecordBuilder,
  oracleOffsetFor,
  oraclePositionFromOffset,
  oracleStreamPositionFromOffset,
  plainDecimal,
  type OracleRecordPositionData,
  type OracleStreamPosition,
} from './records.js';
import { UNSUPPORTED_REDO_VALUE, parseOracleRedoSql, type OracleRedoValue } from './redo-sql.js';
import { Scn } from './scn.js';
import {
  formatOracleDateTime,
  isOracleTemporalType,
  oracleBaseTypeName,
  oracleDateTimeFromEpochNanos,
  oracleEpochNanos,
  parseOracleDateTime,
} from './temporal.js';
import { ColumnMappers } from '../relational/column-mappers.js';
import { CustomConverterFactoryRegistry, CustomConverterRegistry } from '../relational/custom-converters.js';
import { dataCollectionId } from '../relational/topic-naming-strategy.js';
import { DEBEZIUM_VERSION } from '../core/version.js';

export class OracleSourceConnector implements SourceConnector {
  readonly options: NormalizedOracleConnectorOptions;
  private customConverters: CustomConverterRegistry;
  private columnMappers: ColumnMappers;
  private readonly explicitColumnMappers: ColumnMappers | undefined;
  private readonly customConverterFactoryRegistry: CustomConverterFactoryRegistry;
  private task: OracleSourceTask | null = null;
  private started = false;

  constructor(options: OracleConnectorOptions) {
    this.options = normalizeOracleOptions(options);
    this.customConverters = new CustomConverterRegistry(options.customConverters ?? []);
    this.explicitColumnMappers = options.columnMappers;
    this.columnMappers = options.columnMappers ?? new ColumnMappers();
    this.customConverterFactoryRegistry = options.customConverterFactoryRegistry ?? new CustomConverterFactoryRegistry();
  }

  version(): string {
    return DEBEZIUM_VERSION;
  }

  taskFactory(): { create(): SourceTask } {
    return {
      create: () => {
        if (this.task !== null) throw new ConnectDataError('Oracle source connector creates one task');
        this.task = new OracleSourceTask(this.options, this.customConverters, this.columnMappers);
        return this.task;
      },
    };
  }

  async start(config: ConnectorConfig, _context: SourceConnectorContext): Promise<void> {
    if (this.started) throw new ConnectDataError('Oracle source connector can only start once');
    this.started = true;
    const configured = await this.customConverterFactoryRegistry.createFromConfig(config);
    this.customConverters = new CustomConverterRegistry([
      ...this.customConverters.instances(),
      ...configured.instances(),
    ]);
    this.columnMappers = this.explicitColumnMappers ?? ColumnMappers.create(config);
  }

  taskConfigs(maxTasks: number): readonly ConnectorConfig[] {
    if (!Number.isSafeInteger(maxTasks) || maxTasks < 1) {
      throw new ConnectDataError('maxTasks must be a positive safe integer');
    }
    return Object.freeze([Object.freeze({})]);
  }

  async stop(): Promise<void> {
    await this.task?.stop();
  }
}

class OracleSourceTask implements SourceTask {
  private readonly queue: OracleRecordQueue;
  private readonly shutdown = new AbortController();
  private connection: OracleConnection | null = null;
  private olrClient: OracleOlrClient | null = null;
  private incrementalSnapshotConnection: OracleConnection | null = null;
  private signal: AbortSignal | null = null;
  private runOperation: Promise<void> | null = null;
  private incrementalSnapshotRun: Promise<void> | null = null;
  private taskContext: SourceTaskContext | null = null;
  private tables: readonly OracleCapturedTable[] = Object.freeze([]);
  private historyTables: readonly OracleCapturedTable[] = Object.freeze([]);
  private recordBuilder: OracleRecordBuilder | null = null;
  private databaseName = '';
  private position: Scn | null = null;
  private snapshotScn: Scn | null = null;
  private stream: OracleStreamPosition | null = null;
  private nextWatermark: { readonly throughScn: Scn; readonly resumeScn: Scn } | null = null;
  private lastIdleOffsetAt = 0;
  private lastIdleStream: OracleStreamPosition | null = null;
  private readonly unresolvedTables = new Set<string>();
  private olrConnected = false;
  private incrementalContext = createOracleIncrementalSnapshotContext('');
  private readonly incrementalWindow = new Map<string, Readonly<Record<string, unknown>>>();
  private readonly incrementalChangedKeys = new Set<string>();
  private incrementalWindowCollection: string | null = null;
  private incrementalWindowTable: OracleCapturedTable | null = null;
  private incrementalWindowKeyColumns: readonly string[] = Object.freeze([]);
  private incrementalWindowSignalMetadata: Readonly<Record<string, string>> | null = null;
  private readonly watermarkWaiters = new Map<string, (error?: Error) => void>();
  private signalOperations: Promise<void> = Promise.resolve();
  private lastCommittedOffset: SourceOffset | null = null;
  private finished = false;
  private started = false;

  constructor(
    private readonly options: NormalizedOracleConnectorOptions,
    private readonly customConverters: CustomConverterRegistry,
    private readonly columnMappers: ColumnMappers,
  ) {
    this.queue = new OracleRecordQueue(options.maxBufferedTransactions);
  }

  async start(_config: ConnectorConfig, context: SourceTaskContext): Promise<void> {
    if (this.started) throw new ConnectDataError('Oracle source task can only start once');
    this.started = true;
    this.taskContext = context;
    this.signal = AbortSignal.any([context.signal, this.shutdown.signal]);
    const signal = this.signal;
    const partition: SourcePartition = Object.freeze({ server: this.options.topicPrefix });
    this.connection = new OracleConnection(this.options);
    try {
      await this.connection.connect();
      if (signal.aborted) throw signal.reason;
      const databaseName = await this.connection.readDatabaseName(signal);
      this.databaseName = databaseName;
      this.historyTables = await this.connection.readTables(
        signal,
        !this.options.schemaHistoryStoreOnlyCapturedTablesDdl,
      );
      this.tables = Object.freeze(this.historyTables.filter((table) =>
        this.connection!.isIncludedTable(table.schema, table.name)));
      const savedOffset = await context.offsets.getOffset(partition);
      this.lastCommittedOffset = savedOffset;
      const historyRecords = await this.options.schemaHistoryStore.load();
      if (savedOffset !== null && historyRecords.length > 0) {
        this.restoreSchemaHistory(historyRecords, savedOffset);
        this.tables = Object.freeze(this.historyTables.filter((table) =>
          this.connection!.isIncludedTable(table.schema, table.name)));
      }
      this.recordBuilder = new OracleRecordBuilder(
        this.options,
        partition,
        databaseName,
        this.customConverters,
        this.columnMappers,
      );
      this.incrementalContext = createOracleIncrementalSnapshotContext(databaseName, savedOffset ?? undefined);
      this.position = oraclePositionFromOffset(savedOffset);
      this.stream = oracleStreamPositionFromOffset(savedOffset);
      this.snapshotScn = validOffsetScn(savedOffset?.snapshot_scn);
      if (this.options.signalDataCollection !== null && !this.tables.some((table) => this.isSignalTable(table))) {
        throw new ConnectDataError(
          `Oracle signal data collection '${this.options.signalDataCollection.identifier}' was not found`,
        );
      }

      if (this.options.snapshotter.shouldStream() && this.options.connectionAdapter !== 'OLR' &&
        await this.connection.readRedoThreadCount(signal) > 1) {
        process.emitWarning('Oracle Real Application Clusters are not supported: changes made on another instance can be missed', {
          code: 'DEBEZIUM_ORACLE_RAC',
        });
      }
      if (!this.options.snapshotter.shouldStream() && savedOffset?.snapshot_completed === true) {
        this.finished = true;
        this.queue.finish();
        await this.connection.close();
        await this.options.schemaHistoryStore.close?.();
        return;
      }
      const savedPositionAvailable = this.options.snapshotMode === 'when_needed' && savedOffset !== null
        ? this.stream !== null && await this.isSavedPositionAvailable(this.stream, signal)
        : null;
      const snapshotData = this.shouldSnapshot(savedOffset, savedPositionAvailable);
      const snapshotSchema = this.options.snapshotter.shouldSnapshotSchema(
        savedOffset !== null,
        isSnapshotInProgress(savedOffset),
      );
      if (snapshotData || snapshotSchema) {
        const snapshotState = await this.connection.readSnapshotState(signal);
        this.startAt(snapshotState);
        this.runOperation = this.runPipeline(snapshotState.scn, signal, snapshotData, snapshotSchema);
      } else if (!this.options.snapshotter.shouldStream()) {
        this.finished = true;
        this.queue.finish();
        await this.connection.close();
        await this.options.schemaHistoryStore.close?.();
        return;
      } else if (this.options.snapshotMode === 'recovery') {
        this.startAt(await this.connection.readSnapshotState(signal));
        this.runOperation = this.runPipeline(null, signal);
      } else {
        if (this.position === null) {
          this.startAt(await this.connection.readSnapshotState(signal));
        }
        this.runOperation = this.runPipeline(null, signal);
      }
      void this.runOperation.catch((error: unknown) => {
        if (!signal.aborted) {
          const failure = asError(error);
          this.queue.fail(failure);
          context.raiseError(failure);
        }
      }).finally(async () => {
        this.finished = true;
        this.queue.finish();
        await this.connection?.close();
        await this.options.schemaHistoryStore.close?.();
      }).catch((error: unknown) => {
        if (!signal.aborted) context.raiseError(asError(error));
      });
      this.startPendingIncrementalSnapshot();
    } catch (error) {
      this.queue.abort(asError(error));
      await this.incrementalSnapshotConnection?.close().catch(() => undefined);
      await this.connection.close().catch(() => undefined);
      await this.options.schemaHistoryStore.close?.().catch(() => undefined);
      throw error;
    }
  }

  poll(): Promise<readonly SourceRecord[] | null> {
    if (!this.started || this.signal === null) throw new ConnectDataError('Oracle source task has not started');
    return this.queue.take(this.signal);
  }

  isFinished(): boolean {
    return this.finished;
  }

  commitRecord(record: SourceRecord): void {
    this.queue.markProcessed(record);
    this.lastCommittedOffset = record.sourceOffset;
  }

  async commit(): Promise<void> {
    const committedOffset = this.lastCommittedOffset;
    if (this.olrClient !== null && committedOffset !== null) {
      const scn = validOffsetScn(committedOffset.scn);
      if (scn !== null) await this.olrClient.confirm(scn, 0n);
    }
    this.queue.commitActiveBatch();
  }

  async stop(): Promise<void> {
    this.shutdown.abort(new Error('Oracle source task stopped'));
    await this.connection?.interrupt();
    await this.olrClient?.disconnect();
    this.queue.abort(this.signal?.reason ?? new Error('Oracle source task stopped'));
    await this.runOperation?.catch(() => undefined);
    await this.incrementalSnapshotRun?.catch(() => undefined);
    await this.connection?.close().catch(() => undefined);
    await this.incrementalSnapshotConnection?.close().catch(() => undefined);
    await this.options.schemaHistoryStore.close?.().catch(() => undefined);
    for (const complete of this.watermarkWaiters.values()) complete();
    this.watermarkWaiters.clear();
    this.finished = true;
  }

  handleSignal(signal: DebeziumSignal, command?: StandardSignalCommand): Promise<void> {
    return this.serializeSignalOperation(() => this.processSignal(signal, command));
  }

  private startAt(state: OracleSnapshotState): void {
    this.position = state.scn;
    this.snapshotScn = state.scn;
    this.stream = Object.freeze({
      commitScn: state.scn,
      resumeScn: state.resumeScn,
      completedTransactions: null,
      transactionId: null,
      transactionSequence: 0,
    });
  }

  private async runPipeline(
    snapshotScn: Scn | null,
    signal: AbortSignal,
    snapshotData = true,
    snapshotSchema = true,
  ): Promise<void> {
    if (snapshotScn !== null) {
      await this.runSnapshot(snapshotScn, signal, snapshotData, snapshotSchema);
      if (!this.options.snapshotter.shouldStream()) return;
    }
    await this.runStreaming(signal);
  }

  private async runSnapshot(
    snapshotScn: Scn,
    signal: AbortSignal,
    snapshotData = true,
    snapshotSchema = true,
  ): Promise<void> {
    let pending: { readonly table: OracleCapturedTable; readonly row: Readonly<Record<string, unknown>> } | null = null;
    let batch: SourceRecord[] = [];
    const position = snapshotPosition(snapshotScn, this.stream!.resumeScn);
    if (snapshotSchema || snapshotData) {
      for (let index = 0; index < this.historyTables.length; index++) {
        const table = this.historyTables[index];
        if (table === undefined) continue;
        const marker = !snapshotData && index === this.historyTables.length - 1 ? 'last' : 'true';
        await this.appendSchemaHistory(
          position,
          [this.schemaHistoryTableChange('CREATE', table)],
          null,
          marker,
          table.schema,
        );
      }
    }
    if (snapshotSchema && this.options.includeSchemaChanges) {
      for (let index = 0; index < this.tables.length; index++) {
        const table = this.tables[index];
        if (table === undefined) continue;
        const ddl = await this.connection!.readTableMetadataDdl(table, signal);
        const snapshotMarker = !snapshotData && index === this.tables.length - 1 ? 'last' : 'true';
        await this.pushBatch([
          this.recordBuilder!.schemaChange(table, position, null, snapshotMarker, ddl),
        ], signal);
      }
    }
    if (snapshotData) for (const table of this.tables) {
      let lastRowId: string | null = null;
      while (!signal.aborted) {
        const rows = await this.connection!.readSnapshotPage(
          table,
          snapshotScn,
          lastRowId,
          this.options.snapshotFetchSize,
          signal,
        );
        if (rows.length === 0) break;
        for (const row of rows) {
          const rowId = row.__dbz_rowid;
          if (typeof rowId !== 'string') throw new ConnectDataError('Oracle snapshot row did not include its row id');
          if (pending !== null) {
            batch.push(this.recordBuilder!.build(pending.table, 'r', null, pending.row, position, null, 'true'));
            if (batch.length >= this.options.snapshotFetchSize) {
              await this.pushBatch(batch, signal);
              batch = [];
            }
          }
          pending = { table, row };
          lastRowId = rowId;
        }
        if (signal.aborted || rows.length < this.options.snapshotFetchSize) break;
      }
      if (signal.aborted) throw signal.reason ?? new Error('Oracle snapshot stopped');
    }
    if (pending !== null) {
      batch.push(this.recordBuilder!.build(pending.table, 'r', null, pending.row, position, null, 'last'));
    }
    if (batch.length > 0) await this.pushBatch(batch, signal);
  }

  private async appendSchemaHistory(
    position: OracleRecordPositionData,
    tableChanges: readonly SchemaHistoryTableChange[],
    ddl: string | null,
    snapshot?: 'true' | 'last',
    schemaName?: string,
  ): Promise<void> {
    const record: SchemaHistoryRecord = Object.freeze({
      source: Object.freeze({ server: this.options.topicPrefix }),
      position: oracleOffsetFor(position, snapshot),
      databaseName: this.databaseName,
      ...(schemaName === undefined ? {} : { schemaName }),
      ...(ddl === null ? {} : { ddl }),
      tableChanges: Object.freeze([...tableChanges]),
      ts_ms: Date.now(),
    });
    await this.options.schemaHistoryStore.append(record);
  }

  private schemaHistoryTableChange(
    type: SchemaHistoryTableChange['type'],
    table: OracleCapturedTable | null,
    schema?: string,
    name?: string,
  ): SchemaHistoryTableChange {
    const tableSchema = table?.schema ?? schema;
    const tableName = table?.name ?? name;
    if (tableSchema === undefined || tableName === undefined) {
      throw new ConnectDataError('Oracle schema history table changes require a schema and table name');
    }
    return Object.freeze({
      type,
      id: quoteSchemaHistoryTableId(tableSchema, tableName),
      ...(table === null ? {} : { table: this.recordBuilder!.schemaHistoryTable(table) }),
    });
  }

  private restoreSchemaHistory(records: readonly SchemaHistoryRecord[], offset: SourceOffset): void {
    const tables = new Map<string, OracleCapturedTable>();
    let appliedHistory = false;
    for (const record of records) {
      if (!oracleSchemaHistoryPositionAtOrBefore(record.position, offset)) continue;
      for (const change of record.tableChanges ?? []) {
        if (change.previousId !== undefined) {
          const previous = parseSchemaHistoryTableIdParts(change.previousId);
          tables.delete(`${previous[previous.length - 2]}.${previous[previous.length - 1]}`);
        }
        const parts = parseSchemaHistoryTableIdParts(change.id);
        const schema = parts[parts.length - 2]!;
        const name = parts[parts.length - 1]!;
        const id = `${schema}.${name}`;
        if (change.type === 'DROP') {
          tables.delete(id);
          appliedHistory = true;
        } else if (change.table !== undefined) {
          tables.set(id, oracleCapturedTableFromHistory(change));
          appliedHistory = true;
        }
      }
    }
    if (appliedHistory) this.historyTables = Object.freeze([...tables.values()]);
  }

  private async runStreaming(signal: AbortSignal): Promise<void> {
    let failures = 0;
    const onProgress = (): void => { failures = 0; };
    while (!signal.aborted) {
      try {
        if (failures > 0) await this.connection!.reconnect();
        if (this.options.connectionAdapter === 'OLR') await this.runOlrStreaming(signal, onProgress);
        else await this.runLogMinerStreaming(signal, onProgress);
        return;
      } catch (error) {
        if (signal.aborted || !this.canRetryStreaming(error, failures)) throw error;
        await wait(Math.min(RECONNECT_INITIAL_DELAY_MS * 2 ** Math.min(failures, 10), RECONNECT_MAXIMUM_DELAY_MS), signal);
        failures++;
      }
    }
  }

  private canRetryStreaming(error: unknown, failures: number): boolean {
    if (error instanceof OracleOlrDisconnectedError) return this.olrConnected;
    const code = oracleErrorCode(error);
    if (code === null) return false;
    return CONNECTION_ERROR_CODES.has(code) || (LOG_SWITCH_ERROR_CODES.has(code) && failures < MAXIMUM_LOG_SWITCH_RETRIES);
  }

  private async runLogMinerStreaming(signal: AbortSignal, onProgress: () => void): Promise<void> {
    const connection = this.connection!;
    while (!signal.aborted) {
      let resumeScn = await connection.readCurrentScn(signal);
      for (const transaction of await connection.readActiveTransactions(signal)) {
        if (transaction.startScn.compareTo(resumeScn) < 0) resumeScn = transaction.startScn;
      }
      const currentScn = await connection.readCurrentScn(signal);
      if (currentScn.compareTo(this.stream!.commitScn) <= 0) {
        await wait(this.options.logMiningPollIntervalMs, signal);
        continue;
      }
      // Whatever commits after currentScn started at resumeScn or later. That lets the mining window move
      // forward, but only once a commit beyond currentScn proves that LogMiner has shown everything before it.
      if (this.nextWatermark !== null && this.nextWatermark.throughScn.compareTo(this.stream!.commitScn) < 0) {
        this.stream = Object.freeze({ ...this.stream!, resumeScn: this.nextWatermark.resumeScn });
        this.nextWatermark = null;
      }
      this.nextWatermark ??= Object.freeze({ throughScn: currentScn, resumeScn });

      const miningStartScn = this.miningStartScn(this.stream!);
      const oldestAvailableScn = await connection.readFirstAvailableScn(signal);
      if (oldestAvailableScn.isAvailable() && miningStartScn.isAvailable() &&
        oldestAvailableScn.compareTo(miningStartScn.add(Scn.ONE)) > 0) {
        throw new ConnectDataError(
          `Oracle redo retention starts at SCN ${oldestAvailableScn}, after the required mining SCN ${miningStartScn}`,
        );
      }
      const changes = await connection.readLogMinerChanges(
        miningStartScn, this.stream!.commitScn, currentScn, signal,
      );
      onProgress();
      let processed = false;
      for (const group of groupTransactions(changes)) {
        if (signal.aborted) return;
        const deliveredChanges = this.deliveredChanges(group);
        if (deliveredChanges === null) continue;
        if (await this.recordsForTransaction(group, signal, deliveredChanges)) processed = true;
        this.advanceStream(group, null);
      }
      await this.commitIdleOffset();
      if (!processed) await wait(this.options.logMiningPollIntervalMs, signal);
    }
  }

  private miningStartScn(stream: OracleStreamPosition): Scn {
    return (stream.resumeScn.compareTo(stream.commitScn) < 0 ? stream.resumeScn : stream.commitScn).subtract(Scn.ONE);
  }

  /** Returns how many changes of a transaction were already delivered, or null when it needs no more work. */
  private deliveredChanges(group: OracleTransactionChanges): number | null {
    const stream = this.stream!;
    const comparison = group.commitScn.compareTo(stream.commitScn);
    if (comparison > 0) return 0;
    if (comparison < 0 || stream.completedTransactions === null ||
      stream.completedTransactions.includes(group.transactionId)) return null;
    return group.transactionId === stream.transactionId ? stream.transactionSequence : 0;
  }

  private completedTransactionsAt(commitScn: Scn): readonly string[] {
    const stream = this.stream!;
    return stream.commitScn.compareTo(commitScn) === 0 ? stream.completedTransactions ?? [] : [];
  }

  private advanceStream(group: OracleTransactionChanges, transactionSequence: number | null): void {
    const completed = this.completedTransactionsAt(group.commitScn);
    this.stream = Object.freeze({
      commitScn: group.commitScn,
      resumeScn: this.stream!.resumeScn,
      completedTransactions: Object.freeze(transactionSequence === null ? [...completed, group.transactionId] : completed),
      transactionId: transactionSequence === null ? null : group.transactionId,
      transactionSequence: transactionSequence ?? 0,
    });
  }

  /** Saves progress made without captured changes, so that a restart does not need redo logs that are gone by then. */
  private async commitIdleOffset(): Promise<void> {
    const store = this.taskContext?.sourceOffsets;
    const stream = this.stream!;
    if (store === undefined || stream === this.lastIdleStream ||
      Date.now() - this.lastIdleOffsetAt < IDLE_OFFSET_INTERVAL_MS) return;
    const offset = oracleOffsetFor({
      eventScn: stream.commitScn,
      startScn: Scn.NULL,
      commitScn: stream.commitScn,
      snapshotScn: this.snapshotScn,
      transactionId: null,
      sequence: null,
      rowId: null,
      redoSql: null,
      username: null,
      resumeScn: stream.resumeScn,
      ...(stream.completedTransactions === null
        ? {}
        : { transactionSequence: 0, completedTransactions: stream.completedTransactions }),
    });
    const saved = this.incrementalContext.snapshotRunning
      ? this.incrementalContext.store(offset) as SourceOffset
      : offset;
    await store.commitBatch([{ partition: { server: this.options.topicPrefix }, offset: saved }]);
    this.lastCommittedOffset = saved;
    this.lastIdleOffsetAt = Date.now();
    this.lastIdleStream = stream;
  }

  private async runOlrStreaming(signal: AbortSignal, onProgress: () => void): Promise<void> {
    const settings = this.options.openLogReplicator;
    if (settings === null) throw new ConnectDataError('Oracle OLR settings were not configured');
    const client = new OracleOlrClient(settings.host, settings.port, settings.source);
    this.olrClient = client;
    const savedOffset = this.lastCommittedOffset;
    const startScn = validOffsetScn(savedOffset?.scn) ?? this.position ?? await this.connection!.readCurrentScn(signal);
    const replayIndex = offsetIndex(savedOffset?.scn_idx);
    const replayTransactionId = typeof savedOffset?.txId === 'string' ? savedOffset.txId : null;
    let replayScn = replayIndex === null ? null : startScn;
    const transactions = new Map<string, {
      readonly startScn: Scn;
      readonly startTimestamp: Date | null;
      readonly changes: OracleLogMinerChange[];
    }>();
    try {
      await client.connect(startScn, replayIndex === null ? null : 0n, signal);
      this.olrConnected = true;
      while (!signal.aborted && client.isConnected()) {
        const event = await client.readEvent(signal);
        if (event === null) continue;
        onProgress();
        if (replayScn !== null && replayIndex !== null) {
          const comparison = event.checkpointScn.compareTo(replayScn);
          if (comparison < 0 || (comparison === 0 && event.transactionId === replayTransactionId &&
            event.checkpointIndex <= replayIndex)) continue;
          if (comparison > 0) {
            replayScn = null;
          }
        }
        for (const payload of event.payload) {
          if (payload.operation === 'begin') {
            if (event.transactionId !== null) {
              transactions.set(event.transactionId, {
                startScn: event.scn ?? event.checkpointScn,
                startTimestamp: event.timestamp,
                changes: [],
              });
            }
            continue;
          }
          if (payload.operation === 'checkpoint') continue;
          const transactionId = event.transactionId;
          if (transactionId === null) {
            if (payload.operation === 'commit') continue;
            throw new ConnectDataError(`Oracle OLR ${payload.operation} event is missing its transaction id`);
          }
          let transaction = transactions.get(transactionId);
          if (transaction === undefined) {
            transaction = {
              startScn: event.scn ?? event.checkpointScn,
              startTimestamp: event.timestamp,
              changes: [],
            };
            transactions.set(transactionId, transaction);
          }
          if (payload.operation === 'commit') {
            transactions.delete(transactionId);
            if (transaction.changes.length === 0) continue;
            await this.recordsForTransaction(Object.freeze({
              transactionId,
              commitScn: event.checkpointScn,
              firstScn: transaction.changes[0]!.scn,
              changes: Object.freeze([...transaction.changes]),
            }), signal);
            continue;
          }
          transaction.changes.push(olrChange(
            event,
            payload,
            transaction.startScn,
            transaction.startTimestamp,
            transaction.changes.length,
          ));
        }
      }
      if (!signal.aborted) throw new OracleOlrDisconnectedError('Oracle OLR streaming connection closed');
    } finally {
      await client.disconnect();
      if (this.olrClient === client) this.olrClient = null;
    }
  }

  private async reloadTables(signal: AbortSignal): Promise<void> {
    this.historyTables = await this.connection!.readTables(
      signal,
      !this.options.schemaHistoryStoreOnlyCapturedTablesDdl,
    );
    this.tables = Object.freeze(this.historyTables.filter((table) =>
      this.connection!.isIncludedTable(table.schema, table.name)));
    this.recordBuilder!.invalidateTableSchemas();
  }

  private findTable(tables: readonly OracleCapturedTable[], schema: string, name: string): OracleCapturedTable | undefined {
    return tables.find((table) => table.schema === schema && table.name === name);
  }

  /** Finds a captured table, looking in the database once for a table that no DDL event announced. */
  private async capturedTable(schema: string, name: string, signal: AbortSignal): Promise<OracleCapturedTable | null> {
    const known = this.findTable(this.tables, schema, name);
    if (known !== undefined) return known;
    const identifier = `${schema}.${name}`;
    if (this.unresolvedTables.has(identifier) || !this.connection!.isIncludedTable(schema, name)) return null;
    await this.reloadTables(signal);
    const found = this.findTable(this.tables, schema, name);
    if (found === undefined) this.unresolvedTables.add(identifier);
    return found ?? null;
  }

  private changePosition(change: OracleLogMinerChange, sequence: number, rowId: string | null): OracleRecordPositionData {
    return Object.freeze({
      eventScn: change.scn,
      startScn: change.startScn,
      commitScn: change.commitScn,
      ...(this.options.connectionAdapter === 'OLR' ? {
        adapter: 'OLR' as const,
        offsetScn: change.commitScn,
        ...(change.scnIndex === undefined ? {} : { scnIndex: change.scnIndex }),
      } : {
        resumeScn: this.stream!.resumeScn,
        transactionSequence: sequence,
        completedTransactions: this.completedTransactionsAt(change.commitScn),
      }),
      snapshotScn: this.snapshotScn,
      transactionId: change.transactionId,
      sequence: change.sequence,
      rowId,
      redoSql: change.redoSql,
      username: change.username,
      startTimestamp: change.startTimestamp,
      commitTimestamp: change.commitTimestamp,
    });
  }

  private async schemaEvent(
    change: OracleLogMinerChange,
    sequence: number,
    delivered: boolean,
    signal: AbortSignal,
  ): Promise<SourceRecord | null> {
    const ddlTable = parseOracleTableDdl(change.redoSql, change.schema);
    if (ddlTable === null) return null;
    const schema = ddlTable.schema ?? change.schema;
    const tableName = ddlTable.name ?? change.table;
    if (schema === null || tableName === null) return null;
    const changeType = ddlTable.type;
    this.unresolvedTables.clear();
    if (changeType === 'CREATE' || changeType === 'ALTER') await this.reloadTables(signal);
    const currentSchema = ddlTable.renamedName === null ? schema : ddlTable.renamedSchema ?? schema;
    const currentName = ddlTable.renamedName ?? tableName;
    const table = this.findTable(this.tables, currentSchema, currentName);
    const historyTable = this.findTable(this.historyTables, currentSchema, currentName);
    const position = this.changePosition(change, sequence, null);
    const historyScopeIncludesChange = !this.options.schemaHistoryStoreOnlyCapturedTablesDdl ||
      this.connection!.isIncludedTable(schema, tableName) || this.connection!.isIncludedTable(currentSchema, currentName);
    if (!delivered && historyScopeIncludesChange && changeType !== 'TRUNCATE') {
      const historyChanges = ddlTable.renamedName !== null
        ? [
          this.schemaHistoryTableChange('DROP', null, schema, tableName),
          ...(historyTable === undefined
            ? []
            : [this.schemaHistoryTableChange('CREATE', historyTable, currentSchema, currentName)]),
        ]
        : [this.schemaHistoryTableChange(
          changeType,
          changeType === 'DROP' ? null : historyTable ?? null,
          schema,
          tableName,
        )];
      await this.appendSchemaHistory(position, historyChanges, change.redoSql, undefined, schema);
    }
    const record = this.options.includeSchemaChanges && (table !== undefined || ddlTable.renamedName !== null)
      ? this.recordBuilder!.schemaChange(
        table ?? null,
        position,
        change.timestamp,
        undefined,
        change.redoSql,
        changeType,
        ddlTable.renamedName === null ? table?.name ?? null : `${tableName},${ddlTable.renamedName}`,
        table?.schema ?? schema,
      )
      : null;
    if (changeType === 'DROP') {
      const remains = (candidate: OracleCapturedTable): boolean => candidate.schema !== schema || candidate.name !== tableName;
      this.tables = Object.freeze(this.tables.filter(remains));
      this.historyTables = Object.freeze(this.historyTables.filter(remains));
      this.recordBuilder!.invalidateTableSchema(schema, tableName);
    }
    return record;
  }

  /** Emits the remaining records of a transaction and tells whether there were any. */
  private async recordsForTransaction(
    group: OracleTransactionChanges,
    signal: AbortSignal,
    deliveredChanges = 0,
  ): Promise<boolean> {
    const events: (OracleLogicalChangeEvent | OracleSchemaEvent)[] = [];
    const transactionRows = new Map<string, Readonly<Record<string, unknown>>>();
    let eventCount = 0;
    for (const { change, sequence } of withoutRolledBackChanges(group.changes)) {
      const delivered = sequence <= deliveredChanges;
      if (change.operation === 5) {
        const record = await this.schemaEvent(change, sequence, delivered, signal);
        if (record !== null) events.push({ schemaRecord: record, sequence, position: this.changePosition(change, sequence, null) });
        continue;
      }
      if (change.schema === null || change.table === null || change.rowId === null) continue;
      const captured = await this.capturedTable(change.schema, change.table, signal);
      if (captured === null) continue;
      if (++eventCount > this.options.maxTransactionEvents) {
        throw new ConnectDataError(
          `Oracle transaction ${group.transactionId} exceeds maxTransactionEvents=${this.options.maxTransactionEvents}`,
        );
      }
      const { table, beforeRow, afterRow } = await this.rowImages(captured, change, change.rowId, transactionRows, signal);
      const operation = change.operation === 1 ? 'c' : change.operation === 2 ? 'd' : 'u';
      const changedKey = beforeRow === null || afterRow === null
        ? null
        : this.recordBuilder!.changedKey(table, beforeRow, afterRow);
      events.push({
        table,
        operation,
        beforeRow,
        afterRow,
        rowId: change.rowId,
        position: this.changePosition(change, sequence, change.rowId),
        sequence,
        timestamp: change.timestamp,
        signal: this.isSignalTable(table)
          ? signalFromOracleChange(change.operation, beforeRow, afterRow, this.options.incrementalSnapshotWatermarkingStrategy)
          : null,
        images: changedKey === null
          ? [{ operation, beforeRow, afterRow }]
          : [
            {
              operation: 'd',
              beforeRow,
              afterRow: null,
              headers: [{ key: '__debezium.newkey', schema: changedKey.schema, value: changedKey.after }],
            },
            {
              operation: 'c',
              beforeRow: null,
              afterRow,
              headers: [{ key: '__debezium.oldkey', schema: changedKey.schema, value: changedKey.before }],
            },
          ],
      });
    }
    if (!events.some((event) => event.sequence > deliveredChanges)) return false;

    const perCollectionCounts = new Map<string, number>();
    let totalEventCount = 0;
    for (const event of events) {
      if ('schemaRecord' in event) continue;
      const topic = this.options.topicNamingStrategy.dataChangeTopic(dataCollectionId({
        identifier: `${event.table.schema}.${event.table.name}`,
        schema: event.table.schema,
        table: event.table.name,
      }));
      perCollectionCounts.set(topic, (perCollectionCounts.get(topic) ?? 0) + event.images.length);
      totalEventCount += event.images.length;
    }
    let output: SourceRecord[] = [];
    let outputSequence = deliveredChanges;
    const collectionOrder = new Map<string, number>();
    let firstRecord: SourceRecord | null = null;
    let lastRecord: SourceRecord | null = null;
    const flush = async (): Promise<void> => {
      if (output.length === 0) return;
      await this.pushBatch(output, signal);
      output = [];
      if (this.options.connectionAdapter !== 'OLR' && outputSequence > 0) this.advanceStream(group, outputSequence);
    };
    let beginSent = events.some((event) => !('schemaRecord' in event) && event.sequence <= deliveredChanges);
    let order = 0;
    for (const [index, event] of events.entries()) {
      if ('schemaRecord' in event) {
        if (event.sequence <= deliveredChanges) continue;
        output.push(this.storeIncrementalOffset(event.schemaRecord));
        outputSequence = event.sequence;
        await flush();
        continue;
      }
      if (event.sequence <= deliveredChanges) {
        const topic = this.options.topicNamingStrategy.dataChangeTopic(dataCollectionId({
          identifier: `${event.table.schema}.${event.table.name}`,
          schema: event.table.schema,
          table: event.table.name,
        }));
        order += event.images.length;
        collectionOrder.set(topic, (collectionOrder.get(topic) ?? 0) + event.images.length);
        continue;
      }
      const baseOffset = oracleOffsetFor(event.position);
      const offsetBeforeSignal = this.incrementalContext.snapshotRunning
        ? this.incrementalContext.store(baseOffset) as SourceOffset
        : baseOffset;
      if (event.signal !== null) {
        if (this.options.provideTransactionMetadata && !beginSent) {
          const firstCandidate = this.recordBuilder!.build(
            event.table, event.operation, event.beforeRow, event.afterRow, event.position,
            event.timestamp, undefined, offsetBeforeChange(offsetBeforeSignal, outputSequence),
          );
          output.push(this.recordBuilder!.transactionBoundary(
            'BEGIN', group.transactionId, totalEventCount, perCollectionCounts,
            firstCandidate.timestamp ?? Date.now(), firstCandidate.sourceOffset,
          ));
          beginSent = true;
        }
        await flush();
        await this.processTableSignal(event.signal, offsetBeforeChange(offsetBeforeSignal, outputSequence));
      }

      this.deduplicateIncrementalWindow(event.table, event.beforeRow, event.afterRow, event.rowId);
      const sourceOffset = this.incrementalContext.snapshotRunning
        ? this.incrementalContext.store(baseOffset) as SourceOffset
        : baseOffset;
      for (const image of event.images) {
        const record = this.recordBuilder!.build(
          event.table,
          image.operation,
          image.beforeRow,
          image.afterRow,
          event.position,
          event.timestamp,
          undefined,
          sourceOffset,
          image.headers,
        );
        const topic = record.topic ?? '';
        const collectionPosition = (collectionOrder.get(topic) ?? 0) + 1;
        collectionOrder.set(topic, collectionPosition);
        const eventContext: TransactionContext = Object.freeze({
          transactionId: group.transactionId,
          totalEventCount: ++order,
          perDataCollectionEventCount: perCollectionCounts,
        });
        if (this.options.provideTransactionMetadata) {
          this.recordBuilder!.addTransactionBlock(record, eventContext, collectionPosition);
          firstRecord ??= record;
          if (!beginSent) {
            output.push(this.recordBuilder!.transactionBoundary(
              'BEGIN', group.transactionId, totalEventCount, perCollectionCounts,
              record.timestamp ?? Date.now(), record.sourceOffset,
            ));
            beginSent = true;
          }
          lastRecord = record;
        }
        output.push(record);
        if (image.operation === 'd' && this.options.tombstonesOnDelete) output.push(this.recordBuilder!.tombstone(record));
      }
      outputSequence = event.sequence;
      const next = events[index + 1];
      // OLR resumes after a whole message, so records of one message have to stay in one batch.
      if (output.length >= this.options.incrementalSnapshotChunkSize && (event.position.scnIndex === undefined ||
        next === undefined || next.position.scnIndex !== event.position.scnIndex)) await flush();
    }
    if (this.options.provideTransactionMetadata && firstRecord !== null && lastRecord !== null) {
      output.push(this.recordBuilder!.transactionBoundary(
        'END', group.transactionId, totalEventCount, perCollectionCounts,
        firstRecord.timestamp ?? Date.now(), lastRecord.sourceOffset,
      ));
    }
    await flush();
    return true;
  }

  private isSignalTable(table: OracleCapturedTable): boolean {
    const signal = this.options.signalDataCollection;
    return signal !== null && signal.schema.toLowerCase() === table.schema.toLowerCase() &&
      signal.table.toLowerCase() === table.name.toLowerCase();
  }

  private deduplicateIncrementalWindow(
    table: OracleCapturedTable,
    before: Readonly<Record<string, unknown>> | null,
    after: Readonly<Record<string, unknown>> | null,
    rowId: string | null,
  ): void {
    if (!this.incrementalContext.deduplicationNeeded ||
      this.incrementalWindowCollection !== oracleTableIdentifier(this.databaseName, table).toLowerCase()) return;
    if (this.incrementalWindowKeyColumns.some((column) => column.toUpperCase() === 'ROWID')) {
      if (rowId !== null) {
        const serialized = serializeOracleKey(table, ['ROWID'], [rowId]);
        this.incrementalChangedKeys.add(serialized);
        this.incrementalWindow.delete(serialized);
      }
      return;
    }
    for (const row of [before, after]) {
      if (row === null) continue;
      const key = this.incrementalWindowKeyColumns.map((column) => lookupRowValue(row, column));
      if (key.some((value) => value === undefined || value === null)) continue;
      const serialized = serializeOracleKey(table, this.incrementalWindowKeyColumns, key);
      this.incrementalChangedKeys.add(serialized);
      this.incrementalWindow.delete(serialized);
    }
  }

  private serializeSignalOperation(operation: () => Promise<void>): Promise<void> {
    const current = this.signalOperations.then(operation);
    this.signalOperations = current.catch(() => undefined);
    return current;
  }

  /** Anyone who can write a signal row could stop the capture if mistakes in it were errors. */
  private async processTableSignal(signal: DebeziumSignal, sourceOffset: SourceOffset | null): Promise<void> {
    const command = parseStandardSignalCommand(signal) ?? undefined;
    const processed = this.serializeSignalOperation(() => this.processSignal(signal, command, sourceOffset));
    if (command?.action === 'snapshot-window-open' || command?.action === 'snapshot-window-close') await processed;
    else await processed.catch((error: unknown) => warnIgnoredSignal(signal, error));
  }

  private async processSignal(
    signal: DebeziumSignal,
    command?: StandardSignalCommand,
    sourceOffset: SourceOffset | null = this.lastCommittedOffset,
  ): Promise<void> {
    const parsed = command ?? parseStandardSignalCommand(signal) ?? undefined;
    if (parsed === undefined) return rejectUnreadableSignal(signal);
    if (parsed.action === 'execute-snapshot') {
      if (parsed.type !== 'INCREMENTAL') {
        throw new ConnectDataError('Oracle signal snapshots support type=INCREMENTAL');
      }
      if (this.options.signalDataCollection === null) {
        throw new ConnectDataError('Oracle incremental snapshots require signal.data.collection');
      }
      const collections = this.expandSnapshotCollections(parsed.dataCollections);
      if (collections.length === 0) {
        throw new ConnectDataError('The incremental snapshot signal did not match any captured Oracle tables');
      }
      const additionalConditions = this.expandSnapshotConditions(parsed.additionalConditions);
      this.incrementalContext.addDataCollectionNamesToSnapshot(
        signal.id,
        collections,
        additionalConditions,
        parsed.surrogateKey ?? '',
      );
      this.startPendingIncrementalSnapshot();
      return;
    }
    if (parsed.action === 'stop-snapshot') {
      for (const pattern of parsed.dataCollections ?? []) compileSnapshotPattern(pattern);
      this.incrementalContext.requestSnapshotStop(parsed.dataCollections, (pattern, identifier) => {
        const compiled = compileSnapshotPattern(pattern);
        return compiled.test(identifier) || compiled.test(identifier.split('.').slice(-2).join('.'));
      });
      return;
    }
    if (parsed.action === 'pause-snapshot') {
      this.incrementalContext.pauseSnapshot();
      return;
    }
    if (parsed.action === 'resume-snapshot') {
      this.incrementalContext.resumeSnapshot();
      this.startPendingIncrementalSnapshot();
      return;
    }
    if (parsed.action === 'snapshot-window-open' || parsed.action === 'snapshot-window-close') {
      await this.processSnapshotWindowSignal(signal.id, parsed.action, sourceOffset);
    }
  }

  private expandSnapshotCollections(patterns: readonly string[]): readonly string[] {
    const matched = new Set<string>();
    for (const pattern of patterns) {
      const compiled = compileSnapshotPattern(pattern);
      for (const table of this.tables) {
        if (this.isSignalTable(table)) continue;
        const fullIdentifier = oracleTableIdentifier(this.databaseName, table);
        const shortIdentifier = `${table.schema}.${table.name}`;
        if (compiled.test(fullIdentifier) || compiled.test(shortIdentifier)) matched.add(fullIdentifier);
      }
    }
    return Object.freeze([...matched]);
  }

  private expandSnapshotConditions(conditions: readonly { readonly dataCollectionPattern: string; readonly filter: string | null }[]) {
    const expanded: { readonly dataCollectionPattern: string; readonly filter: string | null }[] = [];
    for (const condition of conditions) {
      const compiled = compileSnapshotPattern(condition.dataCollectionPattern);
      for (const table of this.tables) {
        if (this.isSignalTable(table)) continue;
        const fullIdentifier = oracleTableIdentifier(this.databaseName, table);
        const shortIdentifier = `${table.schema}.${table.name}`;
        if (!compiled.test(fullIdentifier) && !compiled.test(shortIdentifier)) continue;
        expanded.push({
          dataCollectionPattern: `^${escapeRegExp(fullIdentifier)}$`,
          filter: condition.filter,
        });
      }
    }
    return Object.freeze(expanded);
  }

  private startPendingIncrementalSnapshot(): void {
    if (this.incrementalSnapshotRun !== null || !this.incrementalContext.snapshotRunning ||
      this.signal === null || this.signal.aborted || this.finished) return;
    let tracked: Promise<void>;
    tracked = this.runIncrementalSnapshot().catch((error: unknown) => {
      if (!this.signal?.aborted) {
        const failure = asError(error);
        this.queue.fail(failure);
        this.taskContext?.raiseError(failure);
      }
    }).finally(() => {
      if (this.incrementalSnapshotRun === tracked) this.incrementalSnapshotRun = null;
      if (!this.signal?.aborted && this.incrementalContext.snapshotRunning &&
        !this.incrementalContext.snapshotPaused) this.startPendingIncrementalSnapshot();
    });
    this.incrementalSnapshotRun = tracked;
  }

  private async runIncrementalSnapshot(): Promise<void> {
    const signal = this.signal!;
    let failures = 0;
    let definitionReloaded = false;
    while (!signal.aborted && !this.finished && this.incrementalContext.snapshotRunning) {
      const connection = new OracleConnection(this.options);
      this.incrementalSnapshotConnection = connection;
      let connected = false;
      try {
        await connection.connect();
        connected = true;
        await this.readIncrementalSnapshotChunks(connection, signal, () => {
          failures = 0;
          definitionReloaded = false;
        });
      } catch (error) {
        if (signal.aborted) return;
        await this.serializeSignalOperation(async () => this.revertIncrementalChunk());
        const code = oracleErrorCode(error);
        const current = this.incrementalContext.currentDataCollection;
        if (code !== null && CONNECTION_ERROR_CODES.has(code)) {
          await wait(Math.min(RECONNECT_INITIAL_DELAY_MS * 2 ** Math.min(failures++, 10), RECONNECT_MAXIMUM_DELAY_MS), signal);
        } else if (connected && current !== null && this.incrementalContext.beforeFirstRow) {
          warnSkippedSnapshot(current.identifier, error);
          this.completeCurrentSnapshotCollection();
        } else if ((code === 'ORA-00942' || code === 'ORA-00904') && !definitionReloaded) {
          // The table or a column was dropped after its definition was read, which the next attempt finds out.
          definitionReloaded = true;
        } else {
          throw error;
        }
      } finally {
        if (this.incrementalSnapshotConnection === connection) this.incrementalSnapshotConnection = null;
        await connection.close().catch(() => undefined);
      }
    }
    if (!this.incrementalContext.snapshotRunning) this.incrementalContext.unsetCorrelationId();
  }

  private revertIncrementalChunk(): void {
    this.incrementalContext.revertChunk();
    this.incrementalWindow.clear();
    this.incrementalChangedKeys.clear();
    this.incrementalWindowCollection = null;
    this.incrementalWindowTable = null;
    this.incrementalWindowKeyColumns = Object.freeze([]);
    this.incrementalWindowSignalMetadata = null;
  }

  private async readIncrementalSnapshotChunks(
    connection: OracleConnection,
    signal: AbortSignal,
    onProgress: () => void,
  ): Promise<void> {
    let captured: readonly OracleCapturedTable[] | null = null;
    let tableById = new Map<string, OracleCapturedTable>();
    while (!signal.aborted && !this.finished && this.incrementalContext.snapshotRunning) {
      this.applySnapshotStopRequests();
      while (this.incrementalContext.snapshotPaused && !signal.aborted && !this.finished &&
        this.incrementalContext.snapshotRunning) {
        await wait(100, signal);
        this.applySnapshotStopRequests();
      }
      if (signal.aborted || this.finished) return;
      const current = this.incrementalContext.currentDataCollection;
      if (current === null) break;
      if (captured !== this.tables) {
        captured = this.tables;
        tableById = new Map((await connection.readTables(signal)).map((table) => [
          oracleTableIdentifier(this.databaseName, table).toLowerCase(), table,
        ]));
      }
      const table = tableById.get(current.identifier.toLowerCase());
      if (table === undefined) {
        warnSkippedSnapshot(current.identifier, 'the table no longer exists');
        this.completeCurrentSnapshotCollection();
        continue;
      }
      const keyColumns = resolveOracleIncrementalKeyColumns(table, current.surrogateKey);
      this.incrementalWindowCollection = current.identifier.toLowerCase();
      this.incrementalWindowTable = table;
      this.incrementalWindowKeyColumns = keyColumns;
      this.incrementalWindow.clear();
      this.incrementalChangedKeys.clear();

      const chunkId = this.incrementalContext.startNewChunk();
      await this.emitSnapshotWatermark(`${chunkId}-open`, 'snapshot-window-open', current, connection, signal);
      if (signal.aborted || this.finished) return;
      if (captured !== this.tables) continue;

      let maximumKey = this.incrementalContext.maximumKey;
      if (maximumKey === null) {
        maximumKey = await connection.readIncrementalSnapshotMaximumKey(table, keyColumns, current.additionalCondition, signal);
        if (maximumKey === null) {
          await this.emitSnapshotWatermark(`${chunkId}-close`, 'snapshot-window-close', current, connection, signal);
          this.completeCurrentSnapshotCollection();
          continue;
        }
        if (maximumKey.length !== keyColumns.length || maximumKey.some((value) => value === null || value === undefined)) {
          throw new ConnectDataError(`Oracle incremental snapshot for '${current.identifier}' returned an invalid maximum key`);
        }
        this.incrementalContext.setMaximumKey(maximumKey);
        try {
          this.incrementalContext.setTotalRows(await connection.readIncrementalSnapshotRowCount(
            table,
            keyColumns,
            current.additionalCondition,
            maximumKey,
            signal,
          ));
        } catch {
          this.incrementalContext.setTotalRows(null);
        }
      }

      const rows = await connection.readIncrementalSnapshotPage(
        table,
        keyColumns,
        current.additionalCondition,
        this.incrementalContext.chunkEnd,
        maximumKey,
        this.options.incrementalSnapshotChunkSize,
        signal,
      );
      for (const row of rows) {
        const key = keyColumns.map((column) => lookupRowValue(row, column));
        if (key.some((value) => value === undefined || value === null)) {
          throw new ConnectDataError(`Incremental snapshot row from '${current.identifier}' is missing a key value`);
        }
        const serialized = serializeOracleKey(table, keyColumns, key);
        if (!this.incrementalChangedKeys.has(serialized)) this.incrementalWindow.set(serialized, row);
      }
      const lastRow = rows.at(-1);
      const lastKey = lastRow === undefined ? null : keyColumns.map((column) => lookupRowValue(lastRow, column));
      if (lastKey !== null) this.incrementalContext.nextChunkPosition(lastKey);
      else this.incrementalContext.nextChunkPosition(null);
      await this.emitSnapshotWatermark(`${chunkId}-close`, 'snapshot-window-close', current, connection, signal);
      if (signal.aborted || this.finished) return;
      if (rows.length < this.options.incrementalSnapshotChunkSize ||
        lastKey !== null &&
        serializeOracleKey(table, keyColumns, lastKey) === serializeOracleKey(table, keyColumns, maximumKey)) {
        this.completeCurrentSnapshotCollection();
      }
      onProgress();
    }
  }

  private async emitSnapshotWatermark(
    id: string,
    type: 'snapshot-window-open' | 'snapshot-window-close',
    current: NonNullable<IncrementalSnapshotContext<string>['currentDataCollection']>,
    connection: OracleConnection,
    signal: AbortSignal,
  ): Promise<void> {
    const collection = this.options.signalDataCollection;
    if (collection === null) throw new ConnectDataError('Oracle incremental snapshots require signal.data.collection');
    const waitForEvent = this.waitForWatermark(id, signal);
    try {
      if (type === 'snapshot-window-close' && this.options.incrementalSnapshotWatermarkingStrategy === 'insert_delete') {
        await connection.deleteSignal(collection, `${id.slice(0, -'-close'.length)}-open`, signal);
      } else {
        await connection.insertSignal(collection, id, type, this.snapshotWatermarkData(type, current), signal);
      }
      await waitForEvent;
    } catch (error) {
      this.watermarkWaiters.get(id)?.();
      throw error;
    }
  }

  private snapshotWatermarkData(
    type: 'snapshot-window-open' | 'snapshot-window-close',
    current: NonNullable<IncrementalSnapshotContext<string>['currentDataCollection']>,
  ): string {
    if (type === 'snapshot-window-open') {
      const metadata: Record<string, string> = { openWindowTimestamp: new Date().toISOString() };
      if (current.correlationId !== null) metadata.correlationId = current.correlationId;
      metadata.dataCollectionId = current.identifier;
      this.incrementalWindowSignalMetadata = Object.freeze(metadata);
      return JSON.stringify(metadata);
    }
    return JSON.stringify({
      ...(this.incrementalWindowSignalMetadata ?? {}),
      closeWindowTimestamp: new Date().toISOString(),
    });
  }

  private waitForWatermark(id: string, signal: AbortSignal): Promise<void> {
    const reached = new Promise<void>((resolve, reject) => {
      const abort = (): void => complete();
      const complete = (error?: Error): void => {
        signal.removeEventListener('abort', abort);
        this.watermarkWaiters.delete(id);
        if (error === undefined) resolve();
        else reject(error);
      };
      this.watermarkWaiters.set(id, complete);
      signal.addEventListener('abort', abort, { once: true });
      if (signal.aborted) complete();
    });
    // The stream can fail the chunk before the query that wrote the watermark returns.
    reached.catch(() => undefined);
    return reached;
  }

  private async processSnapshotWindowSignal(
    id: string,
    action: 'snapshot-window-open' | 'snapshot-window-close',
    sourceOffset: SourceOffset | null,
  ): Promise<void> {
    if (action === 'snapshot-window-open') {
      if (this.incrementalContext.openWindow(id)) {
        this.incrementalWindow.clear();
        this.incrementalChangedKeys.clear();
      }
      this.watermarkWaiters.get(id)?.();
      return;
    }
    if (!this.incrementalContext.closeWindow(id)) {
      this.watermarkWaiters.get(id)?.();
      return;
    }
    let delivered = this.incrementalContext.lastEventKey;
    try {
      const table = this.incrementalWindowTable;
      const position = oraclePositionForOffset(sourceOffset, this.snapshotScn);
      if (table !== null && position !== null) {
        let batch: SourceRecord[] = [];
        const baseOffset = sourceOffset ?? oracleOffsetFor(position);
        for (const snapshotRow of this.incrementalWindow.values()) {
          const key = this.incrementalWindowKeyColumns.map((column) => lookupRowValue(snapshotRow, column));
          this.incrementalContext.sendEvent(key);
          const snapshotOffset = this.incrementalContext.snapshotRunning
            ? this.incrementalContext.store(baseOffset) as SourceOffset
            : baseOffset;
          batch.push(this.recordBuilder!.build(
            table,
            'r',
            null,
            snapshotRow,
            position,
            new Date(),
            'incremental',
            snapshotOffset,
          ));
          if (batch.length >= this.options.incrementalSnapshotChunkSize) {
            await this.pushBatch(batch, this.signal!);
            batch = [];
            delivered = key;
          }
        }
        if (batch.length > 0) await this.pushBatch(batch, this.signal!);
      }
    } catch (error) {
      this.failSnapshotWindow(id, error, delivered);
    } finally {
      this.incrementalWindow.clear();
      this.incrementalChangedKeys.clear();
      this.incrementalWindowCollection = null;
      this.incrementalWindowTable = null;
      this.incrementalWindowKeyColumns = Object.freeze([]);
      this.incrementalWindowSignalMetadata = null;
      this.watermarkWaiters.get(id)?.();
    }
  }

  /** Hands a row that cannot be delivered to the snapshot, which skips the table or stops the connector. */
  private failSnapshotWindow(id: string, error: unknown, delivered: readonly unknown[] | null): void {
    this.incrementalContext.sendEvent(delivered);
    const fail = this.watermarkWaiters.get(id);
    if (fail === undefined) throw error;
    fail(asError(error));
  }

  private completeCurrentSnapshotCollection(): void {
    this.incrementalContext.nextDataCollection();
    if (!this.incrementalContext.snapshotRunning) this.incrementalContext.unsetCorrelationId();
  }

  private applySnapshotStopRequests(): void {
    this.incrementalContext.applySnapshotStops();
  }

  private storeIncrementalOffset(record: SourceRecord): SourceRecord {
    if (!this.incrementalContext.snapshotRunning) return record;
    return withSourceOffset(record, this.incrementalContext.store(record.sourceOffset) as SourceOffset);
  }

  private shouldSnapshot(offset: SourceOffset | null, savedPositionAvailable: boolean | null): boolean {
    if (this.options.snapshotMode === 'when_needed') {
      return this.options.snapshotter.shouldSnapshotData(
        offset !== null,
        isSnapshotInProgress(offset),
      ) ||
        savedPositionAvailable === false;
    }
    return this.options.snapshotter.shouldSnapshotData(
      offset !== null,
      isSnapshotInProgress(offset),
    );
  }

  private async isSavedPositionAvailable(stream: OracleStreamPosition, signal: AbortSignal): Promise<boolean> {
    const requiredScn = this.miningStartScn(stream);
    const oldestAvailableScn = await this.connection!.readFirstAvailableScn(signal);
    return !oldestAvailableScn.isAvailable() || !requiredScn.isAvailable() ||
      oldestAvailableScn.compareTo(requiredScn.add(Scn.ONE)) <= 0;
  }

  private async pushBatch(records: readonly SourceRecord[], signal: AbortSignal): Promise<void> {
    const pushed = await this.queue.push(records, signal);
    if (!pushed && !signal.aborted) throw new ConnectDataError('Oracle source record queue closed before delivery');
  }

  /**
   * Builds the complete row before and after a change. The redo record supplies the values it contains. The rest
   * comes from an earlier change of the same transaction or, failing that, from a flashback query.
   */
  private async rowImages(
    capturedTable: OracleCapturedTable,
    change: OracleLogMinerChange,
    rowId: string,
    transactionRows: Map<string, Row>,
    signal: AbortSignal,
  ): Promise<{ readonly table: OracleCapturedTable; readonly beforeRow: Row | null; readonly afterRow: Row | null }> {
    let table = capturedTable;
    let changed = changedValues(table, change);
    if (changed === null) {
      await this.reloadTables(signal);
      table = this.findTable(this.tables, table.schema, table.name) ?? table;
      changed = changedValues(table, change);
    }
    const rowKey = `${table.schema}.${table.name}:${rowId}`;
    let beforeRow: Row | null = null;
    if (change.operation !== 1) {
      beforeRow = await this.completeRow(
        table, change, rowId, { ...transactionRows.get(rowKey), ...changed?.matched },
        change.commitScn.subtract(Scn.ONE), signal,
      );
    }
    let afterRow: Row | null = null;
    if (change.operation !== 2) {
      const values: Record<string, unknown> = {};
      for (const column of changed === null ? [] : table.columns) {
        if (Object.hasOwn(changed!.assigned, column.name)) values[column.name] = changed!.assigned[column.name];
        else if (beforeRow !== null && !isStoredOutOfLine(column) && column.virtual !== true) {
          values[column.name] = beforeRow[column.name];
        }
      }
      afterRow = await this.completeRow(table, change, rowId, values, change.commitScn, signal);
      transactionRows.set(rowKey, afterRow);
    } else {
      transactionRows.delete(rowKey);
    }
    return { table, beforeRow, afterRow };
  }

  private async completeRow(
    table: OracleCapturedTable,
    change: OracleLogMinerChange,
    rowId: string,
    values: Row,
    flashbackScn: Scn,
    signal: AbortSignal,
  ): Promise<Row> {
    const missing = table.columns.filter((column) => values[column.name] === undefined ||
      values[column.name] === UNSUPPORTED_REDO_VALUE);
    if (missing.length === 0) return Object.freeze({ ...values });
    let stored: Row | null = null;
    let failure: unknown;
    try {
      stored = await this.connection!.readRow({ ...table, columns: missing }, rowId, flashbackScn, signal);
    } catch (error) {
      const code = oracleErrorCode(error);
      if (signal.aborted || code === null || !FLASHBACK_UNAVAILABLE_ERROR_CODES.has(code)) throw error;
      failure = error;
    }
    const row: Record<string, unknown> = { ...values };
    for (const column of missing) {
      if (stored !== null) row[column.name] = stored[column.name] ?? null;
      else if (isStoredOutOfLine(column)) row[column.name] = unavailableValue(column);
      else if (this.options.connectionAdapter === 'OLR' || column.virtual === true || change.operation === 1 && failure === undefined) {
        row[column.name] = null;
      } else {
        throw new ConnectDataError(
          `Oracle redo at SCN ${change.scn} has no value for ${table.schema}.${table.name}.${column.name}, and the row can ` +
            'no longer be read with a flashback query. Capture needs supplemental logging of all columns: ' +
            `ALTER TABLE "${table.schema}"."${table.name}" ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS`,
          failure === undefined ? undefined : { cause: failure },
        );
      }
    }
    return Object.freeze(row);
  }
}

type Row = Readonly<Record<string, unknown>>;

const IDLE_OFFSET_INTERVAL_MS = 10_000;
const RECONNECT_INITIAL_DELAY_MS = 1_000;
const RECONNECT_MAXIMUM_DELAY_MS = 30_000;
const MAXIMUM_LOG_SWITCH_RETRIES = 5;
const UNAVAILABLE_VALUE = '__debezium_unavailable_value';

function compileSnapshotPattern(pattern: string): RegExp {
  try {
    return new RegExp(`^(?:${pattern})$`, 'i');
  } catch (error) {
    throw new ConnectDataError(`Invalid incremental snapshot data-collection pattern '${pattern}'`, { cause: error });
  }
}

const CONNECTION_ERROR_CODES = new Set([
  'NJS-500', 'NJS-501', 'NJS-503', 'NJS-510', 'NJS-511', 'NJS-513', 'NJS-518', 'NJS-519', 'NJS-521', 'NJS-530',
  'DPI-1010', 'DPI-1080',
  'ORA-00028', 'ORA-00031', 'ORA-01012', 'ORA-01033', 'ORA-01034', 'ORA-01041', 'ORA-01089', 'ORA-01090', 'ORA-01092',
  'ORA-02396', 'ORA-03113', 'ORA-03114', 'ORA-03135', 'ORA-12153', 'ORA-12170', 'ORA-12514', 'ORA-12528', 'ORA-12537',
  'ORA-12541', 'ORA-12543', 'ORA-12545', 'ORA-12547', 'ORA-12570', 'ORA-12571', 'ORA-12583',
]);

// An online log can be archived or overwritten between listing the redo logs and reading them.
const LOG_SWITCH_ERROR_CODES = new Set(['ORA-00310', 'ORA-00334', 'ORA-01284', 'ORA-01291']);

const FLASHBACK_UNAVAILABLE_ERROR_CODES = new Set([
  'ORA-00904', 'ORA-00942', 'ORA-01410', 'ORA-01466', 'ORA-01555', 'ORA-08180', 'ORA-08181', 'ORA-08187', 'ORA-22922',
  'ORA-22924', 'ORA-30052',
]);

function oracleErrorCode(error: unknown): string | null {
  if (!(error instanceof Error)) return null;
  const code = (error as Error & { readonly code?: unknown }).code;
  if (typeof code === 'string' && /^(?:ORA|NJS|DPI)-\d+$/.test(code)) return code;
  return /^(?:Error: )?((?:ORA|NJS|DPI)-\d+)/.exec(error.message)?.[1] ?? null;
}

/** Tells whether Oracle may store a column outside the row, where redo does not carry its complete value. */
function isStoredOutOfLine(column: OracleCapturedTable['columns'][number]): boolean {
  const typeName = oracleBaseTypeName(column.typeName);
  if (['VARCHAR2', 'NVARCHAR2', 'RAW'].includes(typeName)) return (column.dataLength ?? 0) > 4_000;
  return !isOracleTemporalType(typeName) && ![
    'NUMBER', 'FLOAT', 'DECIMAL', 'DEC', 'BINARY_FLOAT', 'BINARY_DOUBLE', 'CHAR', 'NCHAR', 'BOOLEAN', 'ROWID', 'UROWID',
    'INTERVAL YEAR TO MONTH', 'INTERVAL DAY TO SECOND',
  ].includes(typeName);
}

function unavailableValue(column: OracleCapturedTable['columns'][number]): string | Uint8Array {
  return ['BLOB', 'RAW', 'LONG RAW'].includes(oracleBaseTypeName(column.typeName))
    ? Buffer.from(UNAVAILABLE_VALUE)
    : UNAVAILABLE_VALUE;
}

/**
 * Returns the column values a change carries, or null when its statement does not fit the known table definition.
 * A column without a value here has to be read from elsewhere.
 */
function changedValues(
  table: OracleCapturedTable,
  change: OracleLogMinerChange,
): { readonly matched: Row; readonly assigned: Row } | null {
  if (change.beforeRow !== undefined || change.afterRow !== undefined) {
    const emptyIsNull = change.operation !== 3;
    return {
      matched: change.beforeRow == null ? {} : normalizeOlrRow(table, change.beforeRow, emptyIsNull),
      assigned: change.afterRow == null ? {} : normalizeOlrRow(table, change.afterRow, emptyIsNull),
    };
  }
  if (change.redoSql === null) return null;
  try {
    const statement = parseOracleRedoSql(change.redoSql);
    const matched = redoRow(table, statement.matched);
    const assigned = redoRow(table, statement.assigned);
    if (matched === null || assigned === null) return null;
    return { matched: Object.fromEntries(Object.entries(matched).filter(([, value]) => value !== UNSUPPORTED_REDO_VALUE)), assigned };
  } catch (error) {
    if (error instanceof SourceError) return null;
    throw error;
  }
}

function redoRow(table: OracleCapturedTable, values: ReadonlyMap<string, OracleRedoValue>): Row | null {
  const row: Record<string, unknown> = {};
  for (const [name, value] of values) {
    const column = table.columns.find((candidate) => candidate.name === name);
    if (column === undefined) {
      if (name === 'ROWID') continue;
      return null;
    }
    row[name] = isStoredOutOfLine(column) ? UNSUPPORTED_REDO_VALUE : value;
  }
  return row;
}

/** Drops the changes that a rollback to a savepoint or a failed statement undid within the transaction. */
function withoutRolledBackChanges(
  changes: readonly OracleLogMinerChange[],
): readonly { readonly change: OracleLogMinerChange; readonly sequence: number }[] {
  const kept: { readonly change: OracleLogMinerChange; readonly sequence: number }[] = [];
  for (const [index, change] of changes.entries()) {
    if (change.rollback !== true || change.operation === 5) {
      kept.push({ change, sequence: index + 1 });
      continue;
    }
    const undone = change.operation === 1 ? 2 : change.operation === 2 ? 1 : 3;
    const anyRow = change.rowId === null || /^A+$/.test(change.rowId);
    for (let position = kept.length - 1; position >= 0; position--) {
      const candidate = kept[position]!.change;
      if (candidate.operation !== undone || candidate.schema !== change.schema || candidate.table !== change.table ||
        (!anyRow && candidate.rowId !== change.rowId)) continue;
      kept.splice(position, 1);
      break;
    }
  }
  return kept;
}

function offsetBeforeChange(offset: SourceOffset, deliveredChanges: number): SourceOffset {
  return offset.transaction_seq === undefined
    ? offset
    : Object.freeze({ ...offset, transaction_seq: deliveredChanges });
}

interface OracleTransactionChanges {
  readonly transactionId: string;
  readonly commitScn: Scn;
  readonly firstScn: Scn;
  readonly changes: readonly OracleLogMinerChange[];
}

interface OracleLogicalChangeEvent {
  readonly table: OracleCapturedTable;
  readonly operation: 'c' | 'u' | 'd';
  readonly beforeRow: Readonly<Record<string, unknown>> | null;
  readonly afterRow: Readonly<Record<string, unknown>> | null;
  readonly rowId: string;
  readonly position: OracleRecordPositionData;
  readonly sequence: number;
  readonly timestamp: Date | string | null;
  readonly signal: DebeziumSignal | null;
  /** The records to emit: two when an update moved the row to another primary key, otherwise one. */
  readonly images: readonly {
    readonly operation: 'c' | 'u' | 'd';
    readonly beforeRow: Row | null;
    readonly afterRow: Row | null;
    readonly headers?: readonly RecordHeader[];
  }[];
}

interface OracleSchemaEvent {
  readonly schemaRecord: SourceRecord;
  readonly sequence: number;
  readonly position: OracleRecordPositionData;
}

interface PendingRecordBatch {
  readonly records: readonly SourceRecord[];
  /** The same records as a set, because every one of them is looked up. */
  readonly members: ReadonlySet<SourceRecord>;
  readonly processed: Set<SourceRecord>;
  readonly resolve: () => void;
  readonly reject: (error: unknown) => void;
  settled: boolean;
}

class OracleRecordQueue {
  private readonly pending: PendingRecordBatch[] = [];
  private readonly readers = new Set<() => void>();
  private readonly spaceWaiters = new Set<() => void>();
  private active: PendingRecordBatch | null = null;
  private closed = false;
  private finished = false;
  private failure: unknown | null = null;

  constructor(private readonly maxBufferedBatches: number) {}

  async push(records: readonly SourceRecord[], signal: AbortSignal): Promise<boolean> {
    if (records.length === 0) return true;
    while (!signal.aborted && !this.closed && this.failure === null && this.pending.length >= this.maxBufferedBatches) {
      await this.waitForSpace(signal);
    }
    if (signal.aborted || this.closed || this.failure !== null) return false;
    let resolve!: () => void;
    let reject!: (error: unknown) => void;
    const written = new Promise<void>((resolvePromise, rejectPromise) => {
      resolve = resolvePromise;
      reject = rejectPromise;
    });
    this.pending.push({ records: Object.freeze([...records]), members: new Set(records), processed: new Set(), resolve, reject, settled: false });
    this.wakeReaders();
    await written;
    return true;
  }

  async take(signal: AbortSignal): Promise<readonly SourceRecord[] | null> {
    if (this.active !== null) throw new ConnectDataError('Oracle source task polled before committing its previous batch');
    while (this.pending.length === 0 && !this.finished && !this.closed) {
      if (this.failure !== null) throw this.failure;
      if (signal.aborted) throw signal.reason ?? new Error('Oracle source task stopped');
      await this.waitForBatch(signal);
    }
    if (this.failure !== null) throw this.failure;
    if (signal.aborted) throw signal.reason ?? new Error('Oracle source task stopped');
    const batch = this.pending.shift();
    if (batch === undefined) return null;
    this.active = batch;
    this.wakeSpaceWaiters();
    return batch.records;
  }

  markProcessed(record: SourceRecord): void {
    const batch = this.active;
    if (batch === null || !batch.members.has(record)) {
      throw new ConnectDataError('Oracle source task received a commit for a record outside the active batch');
    }
    if (batch.processed.has(record)) throw new ConnectDataError('Oracle source task record was committed more than once');
    batch.processed.add(record);
  }

  commitActiveBatch(): void {
    const batch = this.active;
    if (batch === null) throw new ConnectDataError('Oracle source task has no active record batch to commit');
    if (batch.processed.size !== batch.records.length) {
      throw new ConnectDataError(`Oracle source task committed ${batch.processed.size} of ${batch.records.length} records`);
    }
    this.active = null;
    this.settle(batch, null);
  }

  finish(): void {
    this.finished = true;
    this.wakeReaders();
  }

  fail(error: unknown): void {
    this.failure = error;
    for (const batch of this.pending.splice(0)) this.settle(batch, error);
    if (this.active !== null) {
      this.settle(this.active, error);
      this.active = null;
    }
    this.wakeReaders();
    this.wakeSpaceWaiters();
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
    this.wakeSpaceWaiters();
  }

  private waitForBatch(signal: AbortSignal): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      const finish = (): void => {
        this.readers.delete(onWake);
        signal.removeEventListener('abort', onAbort);
      };
      const onWake = (): void => { finish(); resolve(); };
      const onAbort = (): void => { finish(); reject(signal.reason ?? new Error('Oracle source task stopped')); };
      this.readers.add(onWake);
      signal.addEventListener('abort', onAbort, { once: true });
      if (this.pending.length > 0 || this.finished || this.closed || this.failure !== null) onWake();
    });
  }

  private waitForSpace(signal: AbortSignal): Promise<void> {
    return new Promise<void>((resolve) => {
      const finish = (): void => {
        this.spaceWaiters.delete(onWake);
        signal.removeEventListener('abort', onAbort);
      };
      const onWake = (): void => { finish(); resolve(); };
      const onAbort = (): void => onWake();
      this.spaceWaiters.add(onWake);
      signal.addEventListener('abort', onAbort, { once: true });
      if (this.pending.length < this.maxBufferedBatches || this.closed || this.failure !== null) onWake();
    });
  }

  private wakeReaders(): void {
    for (const wake of [...this.readers]) wake();
  }

  private wakeSpaceWaiters(): void {
    for (const wake of [...this.spaceWaiters]) wake();
  }

  private settle(batch: PendingRecordBatch, error: unknown | null): void {
    if (batch.settled) return;
    batch.settled = true;
    if (error === null) batch.resolve();
    else batch.reject(error);
  }
}

function groupTransactions(changes: readonly OracleLogMinerChange[]): readonly OracleTransactionChanges[] {
  const groups = new Map<string, OracleLogMinerChange[]>();
  for (const change of changes) {
    const key = `${change.commitScn}:${change.transactionId}`;
    const group = groups.get(key) ?? [];
    group.push(change);
    groups.set(key, group);
  }
  return Object.freeze([...groups.values()].map((group) => Object.freeze({
    transactionId: group[0]!.transactionId,
    commitScn: group[0]!.commitScn,
    firstScn: group[0]!.scn,
    changes: Object.freeze(group),
  })).sort((left, right) => {
    const commit = left.commitScn.compareTo(right.commitScn);
    if (commit !== 0) return commit;
    const scn = left.firstScn.compareTo(right.firstScn);
    if (scn !== 0) return scn;
    return left.transactionId.localeCompare(right.transactionId);
  }));
}

function snapshotPosition(scn: Scn, resumeScn: Scn): OracleRecordPositionData {
  return Object.freeze({
    eventScn: scn,
    startScn: Scn.NULL,
    commitScn: scn,
    snapshotScn: scn,
    transactionId: null,
    sequence: null,
    rowId: null,
    redoSql: null,
    username: null,
    resumeScn,
  });
}

// An interrupted incremental snapshot continues from its own context and does not require a new initial snapshot.
function isSnapshotInProgress(offset: SourceOffset | null): boolean {
  return offset?.snapshot !== undefined && offset.snapshot !== 'incremental' && offset.snapshot_completed !== true;
}

function validOffsetScn(value: unknown): Scn | null {
  if (typeof value === 'string' || typeof value === 'bigint' || typeof value === 'number') return Scn.valueOf(value);
  return null;
}

function offsetIndex(value: unknown): bigint | null {
  if (typeof value === 'bigint' && value >= 0n) return value;
  if (typeof value === 'number' && Number.isSafeInteger(value) && value >= 0) return BigInt(value);
  if (typeof value === 'string' && /^\d+$/.test(value)) return BigInt(value);
  return null;
}

function createOracleIncrementalSnapshotContext(
  databaseName: string,
  offset?: SourceOffset,
): IncrementalSnapshotContext<string> {
  const options = {
    parseIdentifier: (identifier: string): string => oracleSnapshotIdentifier(identifier, databaseName),
    stringifyIdentifier: (identifier: string): string => identifier,
    encodeKeys: encodeOracleSnapshotKeys,
    decodeKeys: decodeOracleSnapshotKeys,
    cloneKeys: (keys: readonly unknown[] | null): readonly unknown[] | null =>
      keys === null ? null : decodeOracleSnapshotKeys(encodeOracleSnapshotKeys(keys)),
  };
  return offset === undefined
    ? new IncrementalSnapshotContext(options)
    : IncrementalSnapshotContext.load(offset, options);
}

function oracleSnapshotIdentifier(identifier: string, databaseName: string): string {
  const parts = identifier.split('.').map((part) => part.trim());
  if (parts.length < 2 || parts.some((part) => part.length === 0)) {
    throw new ConnectDataError(`Oracle incremental snapshot table '${identifier}' must include a schema and table`);
  }
  const schema = parts.at(-2)!;
  const table = parts.at(-1)!;
  const database = parts.length < 3 ? databaseName : parts.slice(0, -2).join('.');
  return `${database}.${schema}.${table}`;
}

function oracleTableIdentifier(databaseName: string, table: OracleCapturedTable): string {
  return `${databaseName}.${table.schema}.${table.name}`;
}

function resolveOracleIncrementalKeyColumns(
  table: OracleCapturedTable,
  surrogateKey: string,
): readonly string[] {
  const normalizedSurrogateKey = unquoteOracleIdentifier(surrogateKey.trim()).toUpperCase();
  if (normalizedSurrogateKey === 'ROWID') return Object.freeze(['ROWID']);
  const requestedColumns = surrogateKey.trim().length === 0
    ? table.primaryKey
    : surrogateKey.split(',').map((name) => unquoteOracleIdentifier(name.trim())).filter((name) => name.length > 0);
  if (requestedColumns.length === 0) {
    throw new ConnectDataError(`Oracle incremental snapshots require a primary or surrogate key for '${table.schema}.${table.name}'`);
  }
  const columnsByLowerName = new Map(table.columns.map((column) => [column.name.toLowerCase(), column.name]));
  const keyColumns = requestedColumns.map((name) => {
    const actualName = columnsByLowerName.get(name.toLowerCase());
    if (actualName === undefined) {
      throw new ConnectDataError(`Incremental snapshot key column '${name}' is not present in '${table.schema}.${table.name}'`);
    }
    return actualName;
  });
  return Object.freeze(keyColumns);
}

function unquoteOracleIdentifier(value: string): string {
  return value.startsWith('"') && value.endsWith('"')
    ? value.slice(1, -1).replaceAll('""', '"')
    : value;
}

function encodeOracleSnapshotKeys(keys: readonly unknown[] | null): string {
  try {
    return JSON.stringify(keys === null ? null : keys.map(encodeOracleKeyValue));
  } catch (error) {
    throw new ConnectDataError('Could not serialize Oracle incremental snapshot key', { cause: error });
  }
}

function decodeOracleSnapshotKeys(value: string): readonly unknown[] | null {
  let parsed: unknown;
  try {
    parsed = JSON.parse(value) as unknown;
  } catch (error) {
    if (/^aced0005/i.test(value)) {
      const decoded = decodeJavaSerializedKeyArray(value);
      return decoded === null ? null : Object.freeze(decoded.map(decodeOracleLegacyKeyValue));
    }
    throw new ConnectDataError('Oracle incremental snapshot key contains invalid JSON', { cause: error });
  }
  if (parsed === null) return null;
  if (!Array.isArray(parsed)) throw new ConnectDataError('Oracle incremental snapshot key must be an array or null');
  return Object.freeze(parsed.map(decodeOracleKeyValue));
}

function decodeOracleLegacyKeyValue(value: unknown): unknown {
  if (typeof value === 'bigint' || typeof value === 'number') return String(value);
  if (Array.isArray(value)) return value.map(decodeOracleLegacyKeyValue);
  return value;
}

function encodeOracleKeyValue(value: unknown): unknown {
  if (typeof value === 'bigint') return { $oracle: 'bigint', value: value.toString() };
  if (value instanceof Date) return { $oracle: 'date', value: value.toISOString() };
  if (value instanceof Uint8Array) return { $oracle: 'bytes', value: Buffer.from(value).toString('base64') };
  if (Array.isArray(value)) return value.map(encodeOracleKeyValue);
  if (typeof value === 'object' && value !== null) {
    const encoded: Record<string, unknown> = {};
    for (const name of Object.keys(value).sort()) {
      encoded[name] = encodeOracleKeyValue((value as Record<string, unknown>)[name]);
    }
    return encoded;
  }
  return value;
}

function decodeOracleKeyValue(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(decodeOracleKeyValue);
  if (typeof value !== 'object' || value === null) return value;
  const tagged = value as Record<string, unknown>;
  if (tagged.$oracle === 'bigint' && typeof tagged.value === 'string') return BigInt(tagged.value);
  if (tagged.$oracle === 'date' && typeof tagged.value === 'string') return new Date(tagged.value);
  if (tagged.$oracle === 'bytes' && typeof tagged.value === 'string') return Buffer.from(tagged.value, 'base64');
  const decoded: Record<string, unknown> = {};
  for (const [name, nested] of Object.entries(tagged)) decoded[name] = decodeOracleKeyValue(nested);
  return decoded;
}

function serializeOracleKey(
  table: OracleCapturedTable,
  keyColumns: readonly string[],
  values: readonly unknown[],
): string {
  return JSON.stringify(values.map((value, index) =>
    oracleKeyIdentity(value, table.columns.find((column) => column.name === keyColumns[index])?.typeName)));
}

function oracleKeyIdentity(value: unknown, typeName = ''): unknown {
  if (value instanceof Uint8Array) return Buffer.from(value).toString('hex');
  if (isOracleTemporalType(typeName)) {
    const parsed = value instanceof Date ? parseOracleDateTime(value.toISOString()) : parseOracleDateTime(String(value));
    return parsed === null ? value : oracleEpochNanos(parsed).toString();
  }
  if (typeof value === 'bigint' || typeof value === 'number' || (typeof value === 'string' &&
    ['NUMBER', 'FLOAT', 'DECIMAL', 'DEC'].includes(oracleBaseTypeName(typeName)))) {
    return plainDecimal(String(value)).replace(/(\.\d*?)0+$/, '$1').replace(/\.$/, '');
  }
  return value;
}

function signalFromOracleChange(
  operation: OracleLogMinerChange['operation'],
  beforeRow: Readonly<Record<string, unknown>> | null,
  afterRow: Readonly<Record<string, unknown>> | null,
  strategy: 'insert_insert' | 'insert_delete',
): DebeziumSignal | null {
  if (operation === 1 && afterRow !== null) {
    const id = signalValueAsString(lookupRowValue(afterRow, 'id'));
    const type = signalValueAsString(lookupRowValue(afterRow, 'type'));
    if (id === null || id.length === 0 || type === null || type.length === 0) return null;
    return Object.freeze({ id, type, data: signalValueAsString(lookupRowValue(afterRow, 'data')) ?? '{}' });
  }
  if (operation !== 2 || strategy !== 'insert_delete' || beforeRow === null) return null;
  const id = signalValueAsString(lookupRowValue(beforeRow, 'id'));
  const type = signalValueAsString(lookupRowValue(beforeRow, 'type'));
  if (id === null || !id.endsWith('-open') || type !== 'snapshot-window-open') return null;
  return Object.freeze({
    id: `${id.slice(0, -'-open'.length)}-close`,
    type: 'snapshot-window-close',
    data: signalValueAsString(lookupRowValue(beforeRow, 'data')) ?? '{}',
  });
}

function signalValueAsString(value: unknown): string | null {
  if (typeof value === 'string') return value;
  if (typeof value === 'bigint' || typeof value === 'number') return String(value);
  if (value instanceof Uint8Array) return Buffer.from(value).toString('utf8');
  return null;
}

function lookupRowValue(row: Readonly<Record<string, unknown>>, name: string): unknown {
  if (Object.hasOwn(row, name)) return row[name];
  const match = Object.keys(row).find((candidate) => candidate.toLowerCase() === name.toLowerCase());
  return match === undefined ? undefined : row[match];
}

function olrChange(
  event: OracleOlrEvent,
  payload: OracleOlrPayload,
  startScn: Scn,
  startTimestamp: Date | null,
  payloadIndex: number,
): OracleLogMinerChange {
  const operation = payload.operation === 'insert' ? 1
    : payload.operation === 'delete' ? 2
      : payload.operation === 'update' ? 3
        : payload.operation === 'ddl' ? 5
          : null;
  if (operation === null) throw new ConnectDataError(`Oracle OLR payload '${payload.operation}' is not a change`);
  const commitScn = event.checkpointScn;
  const schema = payload.schema;
  const table = payload.table;
  return Object.freeze({
    scn: event.scn ?? commitScn,
    startScn,
    commitScn,
    transactionId: event.transactionId ?? '',
    rowId: payload.rowId,
    operation,
    schema,
    table,
    sequence: null,
    recordId: `${commitScn}:${event.checkpointIndex}:${payloadIndex}`,
    timestamp: event.timestamp,
    startTimestamp,
    commitTimestamp: event.timestamp,
    redoSql: payload.ddl,
    username: null,
    beforeRow: payload.before,
    afterRow: payload.after,
    scnIndex: event.checkpointIndex,
  });
}

function normalizeOlrRow(
  table: OracleCapturedTable,
  values: Readonly<Record<string, unknown>>,
  absentIsNull: boolean,
): Readonly<Record<string, unknown>> {
  const row: Record<string, unknown> = {};
  for (const column of table.columns) {
    const value = lookupRowValue(values, column.name);
    if (table.primaryKey.includes(column.name) && (value === undefined || value === null)) continue;
    if (value !== undefined) row[column.name] = normalizeOlrColumnValue(column, value);
    else if (absentIsNull) row[column.name] = null;
  }
  return Object.freeze(row);
}

function normalizeOlrColumnValue(column: OracleCapturedTable['columns'][number], value: unknown): unknown {
  const typeName = oracleBaseTypeName(column.typeName);
  if (typeof value === 'string' && ['RAW', 'LONG RAW', 'BLOB', 'BFILE'].includes(typeName)) {
    if (!/^(?:[0-9a-f]{2})*$/i.test(value)) {
      throw new ConnectDataError(`Oracle OLR binary value for ${column.name} is not an even-length hexadecimal string`);
    }
    return Buffer.from(value, 'hex');
  }
  if (isOracleTemporalType(typeName)) {
    if (typeName === 'TIMESTAMP WITH TIME ZONE' && typeof value === 'string' && value.includes(',')) {
      const [epochPart, zonePart] = value.split(',', 2);
      if (epochPart !== undefined && zonePart !== undefined && /^[-+]?\d+$/.test(epochPart)) {
        return olrTimestampWithZone(BigInt(epochPart), zonePart);
      }
    }
    const epoch = exactInteger(value);
    if (epoch !== null) {
      const zoned = typeName === 'TIMESTAMP WITH TIME ZONE' || typeName === 'TIMESTAMP WITH LOCAL TIME ZONE';
      return formatOracleDateTime(oracleDateTimeFromEpochNanos(epoch, zoned ? 0 : null));
    }
  }
  if (typeName === 'INTERVAL YEAR TO MONTH' && typeof value === 'string') {
    const match = /^([+-]?)(\d+)-(\d+)$/.exec(value.trim());
    if (match !== null) {
      const sign = match[1] === '-' ? -1n : 1n;
      return Object.freeze({ years: sign * BigInt(match[2]!), months: sign * BigInt(match[3]!) });
    }
  }
  if (typeName === 'INTERVAL DAY TO SECOND' && typeof value === 'string') {
    const normalized = value.trim().replaceAll(',', ' ');
    const colon = /^([+-]?)(\d+)\s+(\d+):(\d+):(\d+)(?:\.(\d+))?$/.exec(normalized);
    const comma = /^([+-]?)(\d+)\s+(\d+)\s+(\d+)\s+(\d+)\s+(\d+)$/.exec(normalized);
    const match = colon ?? comma;
    if (match !== null) {
      const sign = match[1] === '-' ? -1n : 1n;
      const fraction = (match[6] ?? '').padEnd(9, '0').slice(0, 9);
      return Object.freeze({
        days: sign * BigInt(match[2]!),
        hours: sign * BigInt(match[3]!),
        minutes: sign * BigInt(match[4]!),
        seconds: sign * BigInt(match[5]!),
        fseconds: sign * BigInt(fraction.length === 0 ? '0' : fraction),
      });
    }
  }
  return value;
}

function exactInteger(value: unknown): bigint | null {
  if (typeof value === 'bigint') return value;
  if (typeof value === 'number' && Number.isSafeInteger(value)) return BigInt(value);
  if (typeof value === 'string' && /^[-+]?\d+$/.test(value.trim())) return BigInt(value.trim());
  return null;
}

function olrTimestampWithZone(epochNanos: bigint, zone: string): string {
  const fixedOffset = /^([+-])(\d{2}):(\d{2})$/.exec(zone);
  const offsetMinutes = fixedOffset === null
    ? zoneOffsetMinutes(epochNanos, zone)
    : (Number(fixedOffset[2]) * 60 + Number(fixedOffset[3])) * (fixedOffset[1] === '-' ? -1 : 1);
  return formatOracleDateTime(oracleDateTimeFromEpochNanos(epochNanos, offsetMinutes));
}

function zoneOffsetMinutes(epochNanos: bigint, zone: string): number {
  try {
    const name = new Intl.DateTimeFormat('en-US', { timeZone: zone, timeZoneName: 'longOffset' })
      .formatToParts(new Date(Number(epochNanos / 1_000_000n)))
      .find((part) => part.type === 'timeZoneName')?.value ?? '';
    const match = /^GMT([+-])(\d{2}):(\d{2})/.exec(name);
    return match === null ? 0 : (Number(match[2]) * 60 + Number(match[3])) * (match[1] === '-' ? -1 : 1);
  } catch {
    return 0;
  }
}

function oraclePositionForOffset(
  offset: SourceOffset | null,
  fallbackSnapshotScn: Scn | null,
): OracleRecordPositionData | null {
  const position = oraclePositionFromOffset(offset);
  if (position === null) return null;
  const eventScn = validOffsetScn(offset?.scn) ?? position;
  const transactionId = typeof offset?.txId === 'string' ? offset.txId : null;
  return Object.freeze({
    eventScn,
    startScn: validOffsetScn(offset?.start_scn) ?? Scn.NULL,
    commitScn: position,
    snapshotScn: validOffsetScn(offset?.snapshot_scn) ?? fallbackSnapshotScn,
    transactionId,
    sequence: validOffsetScn(offset?.ssn),
    rowId: typeof offset?.row_id === 'string' ? offset.row_id : null,
    redoSql: typeof offset?.redo_sql === 'string' ? offset.redo_sql : null,
    username: typeof offset?.user_name === 'string' ? offset.user_name : null,
  });
}

function withSourceOffset(record: SourceRecord, sourceOffset: SourceOffset): SourceRecord {
  return new SourceRecord({
    sourcePartition: record.sourcePartition,
    sourceOffset,
    topic: record.topic,
    keySchema: record.keySchema,
    key: record.key,
    valueSchema: record.valueSchema,
    value: record.value,
    timestamp: record.timestamp,
    headers: record.headers,
  });
}

function escapeRegExp(value: string): string {
  return value.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

async function wait(milliseconds: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted || milliseconds === 0) return;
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

function asError(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error), { cause: error });
}

function oracleSchemaHistoryPositionAtOrBefore(recorded: SourceOffset, desired: SourceOffset): boolean {
  const recordedPosition = oraclePositionFromOffset(recorded);
  const desiredPosition = oraclePositionFromOffset(desired);
  if (recordedPosition === null || desiredPosition === null) return false;
  const comparison = recordedPosition.compareTo(desiredPosition);
  if (comparison < 0) return true;
  if (comparison > 0) return false;
  const recordedSnapshot = recorded.snapshot;
  const desiredSnapshot = desired.snapshot;
  if (recordedSnapshot === 'last' && desiredSnapshot === 'true') return false;
  if (recordedSnapshot === 'true' && desiredSnapshot === 'last') return true;
  if ((recordedSnapshot === 'true' || recordedSnapshot === 'last') && desiredSnapshot === undefined) return true;
  if (recordedSnapshot === undefined && desiredSnapshot !== undefined) return false;
  if (desired.ssn === undefined) return true;
  const recordedSequence = validOffsetScn(recorded.ssn)?.toBigInt() ?? 0n;
  const desiredSequence = validOffsetScn(desired.ssn)?.toBigInt() ?? 0n;
  return recordedSequence <= desiredSequence;
}

function oracleCapturedTableFromHistory(
  change: SchemaHistoryTableChange,
): OracleCapturedTable {
  const historyTable = change.table;
  if (historyTable === undefined) throw new ConnectDataError('Oracle schema history table change has no table metadata');
  const parts = parseSchemaHistoryTableIdParts(change.id);
  const schema = parts[parts.length - 2]!;
  const name = parts[parts.length - 1]!;
  const columns = historyTable.columns.map((column, index) => {
    const oracleExtension = column.oracle;
    const octetLength = typeof oracleExtension === 'object' && oracleExtension !== null && !Array.isArray(oracleExtension)
      ? safeOracleInteger((oracleExtension as Record<string, unknown>).octetLength)
      : null;
    const typeExpression = typeof column.typeExpression === 'string' ? column.typeExpression : '';
    const precisionScale = /^\w+(?:\s+\w+)*\s*\(\s*(\d+)(?:\s*,\s*(-?\d+))?\s*\)/i.exec(typeExpression);
    const typeName = column.typeName.toUpperCase();
    const numericType = ['NUMBER', 'DECIMAL', 'DEC', 'FLOAT'].includes(typeName);
    const rawType = ['RAW', 'LONG RAW'].includes(typeName);
    return Object.freeze({
      name: column.name,
      typeName: column.typeName,
      precision: precisionScale === null ? (numericType ? column.length ?? null : null) : Number(precisionScale[1]),
      scale: column.scale ?? (precisionScale?.[2] === undefined ? null : Number(precisionScale[2])),
      nullable: column.optional ?? true,
      ordinal: column.position ?? index + 1,
      dataLength: octetLength ?? (rawType ? column.length ?? null : null),
      charLength: column.length ?? null,
      identity: column.autoIncremented ?? false,
      virtual: column.generated ?? false,
      defaultValueExpression: column.defaultValueExpression ?? null,
      comment: column.comment ?? null,
    });
  });
  return Object.freeze({
    schema,
    name,
    columns: Object.freeze(columns),
    primaryKey: Object.freeze([...historyTable.primaryKeyColumnNames]),
    comment: historyTable.comment ?? null,
  });
}

function safeOracleInteger(value: unknown): number | null {
  if (typeof value === 'number' && Number.isSafeInteger(value)) return value;
  if (typeof value === 'string' && /^-?\d+$/.test(value)) {
    const parsed = Number(value);
    if (Number.isSafeInteger(parsed)) return parsed;
  }
  return null;
}

function parseOracleTableDdl(
  ddl: string | null,
  fallbackSchema: string | null,
): {
  readonly type: SchemaChangeTableType;
  readonly schema: string | null;
  readonly name: string | null;
  readonly renamedSchema: string | null;
  readonly renamedName: string | null;
} | null {
  if (ddl === null) return null;
  let statement = ddl.trimStart();
  while (statement.startsWith('/*') || statement.startsWith('--')) {
    if (statement.startsWith('/*')) {
      const end = statement.indexOf('*/', 2);
      if (end < 0) return null;
      statement = statement.slice(end + 2).trimStart();
    } else {
      const end = statement.indexOf('\n');
      if (end < 0) return null;
      statement = statement.slice(end + 1).trimStart();
    }
  }
  const rename = /^RENAME\s+((?:"(?:[^"]|"")*")|[A-Za-z0-9_$#]+)\s+TO\s+((?:"(?:[^"]|"")*")|[A-Za-z0-9_$#]+)/i.exec(statement);
  if (rename !== null) {
    return Object.freeze({
      type: 'ALTER',
      schema: fallbackSchema,
      name: oracleIdentifier(rename[1]!),
      renamedSchema: null,
      renamedName: oracleIdentifier(rename[2]!),
    });
  }
  const match = /^(CREATE|ALTER|DROP|TRUNCATE)\s+(?:(?:GLOBAL|PRIVATE)\s+TEMPORARY\s+)?TABLE\s+((?:"(?:[^"]|"")*")|[A-Za-z0-9_$#]+)(?:\s*\.\s*((?:"(?:[^"]|"")*")|[A-Za-z0-9_$#]+))?/i.exec(statement);
  if (match === null) return null;
  const operation = match[1]?.toUpperCase();
  if (operation !== 'CREATE' && operation !== 'ALTER' && operation !== 'DROP' && operation !== 'TRUNCATE') return null;
  const firstIdentifier = match[2];
  const secondIdentifier = match[3];
  if (firstIdentifier === undefined) return null;
  const renameMatch =
    /^\s*RENAME\s+TO\s+((?:"(?:[^"]|"")*")|[A-Za-z0-9_$#]+)(?:\s*\.\s*((?:"(?:[^"]|"")*")|[A-Za-z0-9_$#]+))?/i
      .exec(statement.slice(match[0].length));
  const renamedFirstIdentifier = renameMatch?.[1];
  const renamedSecondIdentifier = renameMatch?.[2];
  return Object.freeze({
    type: operation,
    schema: secondIdentifier === undefined ? fallbackSchema : oracleIdentifier(secondIdentifier),
    name: oracleIdentifier(secondIdentifier ?? firstIdentifier),
    renamedSchema: renamedFirstIdentifier === undefined
      ? null
      : renamedSecondIdentifier === undefined ? null : oracleIdentifier(renamedFirstIdentifier),
    renamedName: renamedSecondIdentifier === undefined
      ? renamedFirstIdentifier === undefined ? null : oracleIdentifier(renamedFirstIdentifier)
      : oracleIdentifier(renamedSecondIdentifier),
  });
}

function oracleIdentifier(identifier: string): string {
  return identifier.startsWith('"')
    ? identifier.slice(1, -1).replaceAll('""', '"')
    : identifier.toUpperCase();
}
