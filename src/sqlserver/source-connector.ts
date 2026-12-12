import { ConnectDataError } from '../connect/data.js';
import type {
  ConnectorConfig,
  SourceConnector,
  SourceConnectorContext,
  SourceOffset,
  SourcePartition,
  SourceTask,
  SourceTaskContext,
} from '../connect/connector.js';
import { SourceRecord } from '../connect/record.js';
import type { NormalizedSqlServerConnectorOptions, SqlServerConnectorOptions } from './config.js';
import { normalizeSqlServerOptions } from './config.js';
import { IncrementalSnapshotContext } from '../connect/incremental-snapshot.js';
import { parseStandardSignalCommand, type DebeziumSignal, type StandardSignalCommand } from '../connect/signals.js';
import { decodeJavaSerializedKeyArray } from '../connect/java-object-serialization.js';
import { offsetFor } from './records.js';
import {
  SqlServerConnection,
  type SqlServerCapturedTable,
  type SqlServerCdcChange,
} from './connection.js';
import { Lsn } from './lsn.js';
import { loadSqlServerOffset, SqlServerRecordBuilder } from './records.js';
import { TxLogPosition } from './tx-log-position.js';
import { ColumnMappers } from '../relational/column-mappers.js';
import { CustomConverterFactoryRegistry, CustomConverterRegistry } from '../relational/custom-converters.js';
import { dataCollectionId } from '../relational/topic-naming-strategy.js';
import {
  parseSchemaHistoryTableIdParts,
  quoteSchemaHistoryTableIdParts,
  type SchemaHistoryRecord,
  type SchemaHistoryTableChange,
} from '../connect/schema-history.js';

export class SqlServerSourceConnector implements SourceConnector {
  readonly options: NormalizedSqlServerConnectorOptions;
  private customConverters: CustomConverterRegistry;
  private columnMappers: ColumnMappers;
  private readonly explicitColumnMappers: ColumnMappers | undefined;
  private readonly customConverterFactoryRegistry: CustomConverterFactoryRegistry;
  private task: SqlServerSourceTask | null = null;
  private started = false;

  constructor(options: SqlServerConnectorOptions) {
    this.options = normalizeSqlServerOptions(options);
    this.customConverters = new CustomConverterRegistry(options.customConverters ?? []);
    this.explicitColumnMappers = options.columnMappers;
    this.columnMappers = options.columnMappers ?? new ColumnMappers();
    this.customConverterFactoryRegistry = options.customConverterFactoryRegistry ?? new CustomConverterFactoryRegistry();
  }

  version(): string {
    return '0.1.0';
  }

  taskFactory(): { create(): SourceTask } {
    return {
      create: () => {
        if (this.task !== null) throw new ConnectDataError('SQL Server source connector creates one task');
        this.task = new SqlServerSourceTask(this.options, this.customConverters, this.columnMappers);
        return this.task;
      },
    };
  }

  async start(config: ConnectorConfig, _context: SourceConnectorContext): Promise<void> {
    if (this.started) throw new ConnectDataError('SQL Server source connector can only start once');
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

class SqlServerSourceTask implements SourceTask {
  private readonly queue: SqlServerRecordQueue;
  private readonly shutdown = new AbortController();
  private connection: SqlServerConnection | null = null;
  private incrementalSnapshotConnection: SqlServerConnection | null = null;
  private taskSignal: AbortSignal | null = null;
  private runOperation: Promise<void> | null = null;
  private incrementalSnapshotRun: Promise<void> | null = null;
  private taskContext: SourceTaskContext | null = null;
  private tables: readonly SqlServerCapturedTable[] = Object.freeze([]);
  private historyTables: readonly SqlServerCapturedTable[] = Object.freeze([]);
  private recordBuilder: SqlServerRecordBuilder | null = null;
  private position: TxLogPosition | null = null;
  private eventSerialNo = 0;
  private finished = false;
  private started = false;
  private incrementalContext = createSqlServerIncrementalSnapshotContext();
  private readonly incrementalWindow = new Map<string, Readonly<Record<string, unknown>>>();
  private readonly incrementalChangedKeys = new Set<string>();
  private incrementalWindowCollection: string | null = null;
  private incrementalWindowTable: SqlServerCapturedTable | null = null;
  private incrementalWindowKeyColumns: readonly string[] = Object.freeze([]);
  private incrementalWindowSignalMetadata: Readonly<Record<string, string>> | null = null;
  private readonly watermarkWaiters = new Map<string, () => void>();
  private signalOperations: Promise<void> = Promise.resolve();
  private lastCommittedOffset: SourceOffset | null = null;

  constructor(
    private readonly options: NormalizedSqlServerConnectorOptions,
    private readonly customConverters: CustomConverterRegistry,
    private readonly columnMappers: ColumnMappers,
  ) {
    this.queue = new SqlServerRecordQueue(options.maxBufferedTransactions);
  }

  async start(_config: ConnectorConfig, context: SourceTaskContext): Promise<void> {
    if (this.started) throw new ConnectDataError('SQL Server source task can only start once');
    this.started = true;
    this.taskContext = context;
    this.taskSignal = AbortSignal.any([context.signal, this.shutdown.signal]);
    const signal = this.taskSignal;
    const partition: SourcePartition = Object.freeze({ server: this.options.topicPrefix, database: this.options.database });
    this.recordBuilder = new SqlServerRecordBuilder(
      this.options,
      partition,
      this.customConverters,
      this.columnMappers,
    );
    this.connection = new SqlServerConnection(this.options.database, this.options.connection);
    try {
      await this.connection.connect();
      if (signal.aborted) throw signal.reason;
      if (!await this.connection.hasCdc(signal)) {
        throw new ConnectDataError(`Change Data Capture is not enabled for SQL Server database ${this.options.database}`);
      }
      const discoveredTables = await this.connection.readCapturedTables(signal);
      this.historyTables = Object.freeze(discoveredTables.filter((table) =>
        !this.options.schemaHistoryStoreOnlyCapturedTablesDdl || this.includesTable(table)));
      this.tables = Object.freeze(this.historyTables.filter((table) => this.includesTable(table)));
      const savedOffset = await context.offsets.getOffset(partition);
      this.lastCommittedOffset = savedOffset;
      const historyRecords = await this.options.schemaHistoryStore.load();
      if (savedOffset !== null && historyRecords.length > 0) {
        this.historyTables = restoreSqlServerSchemaHistory(
          historyRecords,
          savedOffset,
          this.historyTables,
          this.options.database,
        );
        this.tables = Object.freeze(this.historyTables.filter((table) => this.includesTable(table)));
      }
      this.incrementalContext = createSqlServerIncrementalSnapshotContext(savedOffset ?? undefined);
      this.position = loadSqlServerOffset(savedOffset);
      this.eventSerialNo = safeOffsetInteger(savedOffset?.event_serial_no) ?? 0;
      const snapshotAlreadyFinished = savedOffset?.snapshot_completed === true;
      if (!this.options.snapshotter.shouldStream() && snapshotAlreadyFinished) {
        this.finished = true;
        this.queue.finish();
        await this.connection.close();
        await this.options.schemaHistoryStore.close?.();
        return;
      }

      const savedPositionAvailable = (this.options.snapshotMode === 'when_needed' ||
        this.options.snapshotMode === 'when_needed_no_data') && savedOffset !== null
        ? this.position !== null && await this.isSavedPositionAvailable(this.position, signal)
        : null;
      const snapshotData = this.shouldSnapshot(savedOffset, savedPositionAvailable);
      const snapshotSchema = this.options.snapshotter.shouldSnapshotSchema(
        savedOffset !== null,
        savedOffset?.snapshot !== undefined && savedOffset.snapshot_completed !== true,
      );
      let transaction: import('mssql').Transaction | null = null;
      if (snapshotData || snapshotSchema) {
        transaction = await this.connection.beginTransaction(this.options.snapshotIsolationMode, signal);
        const snapshotLsn = await this.connection.readSnapshotPosition(signal, transaction);
        this.position = snapshotPosition(snapshotLsn);
        this.runOperation = this.runPipeline(transaction, signal, snapshotData, snapshotSchema);
      } else if (!this.options.snapshotter.shouldStream()) {
        this.finished = true;
        this.queue.finish();
        await this.connection.close();
        await this.options.schemaHistoryStore.close?.();
        return;
      } else {
        if (this.options.snapshotMode === 'recovery' ||
          this.options.snapshotMode === 'when_needed_no_data' && savedPositionAvailable === false) {
          this.position = snapshotPosition(await this.connection.readSnapshotPosition(signal));
          await this.advancePastSnapshot(signal);
        } else if (savedOffset === null || this.position === null) {
          if (this.options.snapshotMode === 'initial') {
            throw new ConnectDataError('SQL Server initial snapshot offset is missing; the snapshot should be restarted');
          }
          this.position = snapshotPosition(await this.connection.readSnapshotPosition(signal));
          await this.advancePastSnapshot(signal);
        } else if (savedOffset.snapshot_completed === true) {
          await this.advancePastSnapshot(signal);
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
      await this.connection.close().catch(() => undefined);
      await this.options.schemaHistoryStore.close?.().catch(() => undefined);
      throw error;
    }
  }

  poll(): Promise<readonly SourceRecord[] | null> {
    if (!this.started) throw new ConnectDataError('SQL Server source task has not started');
    return this.queue.take(this.taskSignal!);
  }

  isFinished(): boolean {
    return this.finished;
  }

  commitRecord(record: SourceRecord): void {
    this.queue.markProcessed(record);
    this.lastCommittedOffset = record.sourceOffset;
    const builder = this.recordBuilder!;
    const recordPosition = builder.recordPosition(record);
    this.position = recordPosition.position;
    this.eventSerialNo = recordPosition.eventSerialNo;
  }

  commit(): void {
    this.queue.commitActiveBatch();
  }

  async stop(): Promise<void> {
    this.shutdown.abort(new Error('SQL Server source task stopped'));
    this.queue.abort(this.taskSignal?.reason ?? new Error('SQL Server source task stopped'));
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

  private async runPipeline(
    transaction: import('mssql').Transaction | null,
    signal: AbortSignal,
    snapshotData = true,
    snapshotSchema = true,
  ): Promise<void> {
    let activeTransaction = transaction;
    try {
      if (activeTransaction !== null) {
        await this.runSnapshot(activeTransaction, signal, snapshotData, snapshotSchema);
        activeTransaction = null;
        if (!this.options.snapshotter.shouldStream()) return;
        await this.advancePastSnapshot(signal);
      }
      await this.runStreaming(signal);
    } catch (error) {
      if (activeTransaction !== null) await activeTransaction.rollback().catch(() => undefined);
      throw error;
    }
  }

  private async runSnapshot(
    transaction: import('mssql').Transaction,
    signal: AbortSignal,
    snapshotData = true,
    snapshotSchema = true,
  ): Promise<void> {
    let pending: { readonly table: SqlServerCapturedTable; readonly row: Readonly<Record<string, unknown>> } | null = null;
    let batch: SourceRecord[] = [];
    let committed = false;
    const snapshotPositionValue = this.position!;
    try {
      if (snapshotSchema || snapshotData) {
        for (let index = 0; index < this.historyTables.length; index++) {
          const table = this.historyTables[index];
          if (table === undefined) continue;
          const snapshotMarker = !snapshotData && index === this.historyTables.length - 1 ? 'last' : 'true';
          await this.appendSchemaHistory(table, snapshotPositionValue, snapshotMarker);
        }
      }
      if (snapshotSchema && this.options.includeSchemaChanges) {
        for (let index = 0; index < this.tables.length; index++) {
          const table = this.tables[index];
          if (table === undefined) continue;
          const snapshotMarker = !snapshotData && index === this.tables.length - 1 ? 'last' : 'true';
          await this.pushBatch([
            this.recordBuilder!.schemaChange(table, snapshotPositionValue, null, snapshotMarker),
          ], signal);
        }
      }
      if (snapshotData) {
        for (const table of this.tables) {
          let lastKey: readonly unknown[] | null = null;
          let offset = 0;
          while (!signal.aborted) {
            const rows = await this.connection!.readSnapshotPage(
              table,
              transaction,
              signal,
              this.options.snapshotFetchSize,
              lastKey,
              offset,
              this.options.snapshotIsolationMode === 'exclusive',
            );
            if (rows.length === 0) break;
            for (const row of rows) {
              if (pending !== null) {
                batch.push(this.recordBuilder!.build(
                  pending.table,
                  'r',
                  null,
                  pending.row,
                  snapshotPositionValue,
                  null,
                  'true',
                ));
                pending = null;
                if (batch.length >= this.options.snapshotFetchSize) {
                  await this.pushBatch(batch, signal);
                  batch = [];
                }
              }
              pending = { table, row };
              if (table.primaryKey.length === 0) offset += 1;
              else lastKey = table.primaryKey.map((name) => row[name]);
            }
            if (signal.aborted || rows.length < this.options.snapshotFetchSize) break;
          }
          if (signal.aborted) throw signal.reason ?? new Error('SQL Server snapshot stopped');
        }
      }
      if (batch.length > 0) {
        await this.pushBatch(batch, signal);
        batch = [];
      }
      if (signal.aborted) throw signal.reason ?? new Error('SQL Server snapshot stopped');
      await transaction.commit();
      committed = true;
      if (pending !== null) {
        await this.pushBatch([this.recordBuilder!.build(
          pending.table,
          'r',
          null,
          pending.row,
          snapshotPositionValue,
          null,
          'last',
        )], signal);
      }
    } finally {
      if (!committed) await transaction.rollback().catch(() => undefined);
    }
  }

  private async appendSchemaHistory(
    table: SqlServerCapturedTable,
    position: TxLogPosition,
    snapshot: 'true' | 'last',
  ): Promise<void> {
    const record: SchemaHistoryRecord = Object.freeze({
      source: Object.freeze({ server: this.options.topicPrefix, database: this.options.database }),
      position: offsetFor(position, 0, snapshot),
      databaseName: this.options.database,
      schemaName: table.schema,
      tableChanges: Object.freeze([this.schemaHistoryTableChange(table)]),
      ts_ms: Date.now(),
    });
    await this.options.schemaHistoryStore.append(record);
  }

  private schemaHistoryTableChange(table: SqlServerCapturedTable): SchemaHistoryTableChange {
    return Object.freeze({
      type: 'CREATE',
      id: quoteSchemaHistoryTableIdParts([table.database, table.schema, table.name]),
      table: this.recordBuilder!.schemaHistoryTable(table),
    });
  }

  private async runStreaming(signal: AbortSignal): Promise<void> {
    const connection = this.connection!;
    while (!signal.aborted) {
      if (this.tables.length === 0) {
        await wait(500, signal);
        continue;
      }
      const maxLsn = await connection.readMaxLsn(signal);
      const position = this.position;
      if (!maxLsn.isAvailable()) {
        await wait(250, signal);
        continue;
      }
      const boundaryLsn = await connection.readToLsn(
        position?.commitLsn.isAvailable() === true ? position.commitLsn : null,
        this.options.maxTransactionsPerIteration,
        signal,
      );
      const toLsn = boundaryLsn.isAvailable() && boundaryLsn.compareTo(maxLsn) < 0 ? boundaryLsn : maxLsn;
      if (position !== null && position.commitLsn.compareTo(toLsn) >= 0) {
        await wait(250, signal);
        continue;
      }
      const changeStreams: AsyncGenerator<SqlServerCdcChange, void, void>[] = [];
      for (const table of this.tables) {
        if (signal.aborted) return;
        const minLsn = await connection.readMinLsn(table.captureInstance, signal);
        if (!minLsn.isAvailable()) continue;
        if (minLsn.compareTo(maxLsn) > 0) continue;
        if (position !== null && position.commitLsn.isAvailable() && position.commitLsn.compareTo(minLsn) < 0) {
          throw new ConnectDataError(
            `SQL Server CDC retention for ${table.schema}.${table.name} starts at ${minLsn}, after the saved offset ${position.commitLsn}`,
          );
        }
        const fromLsn = position?.commitLsn.isAvailable() === true ? position.commitLsn : minLsn;
        changeStreams.push(readSqlServerTableChanges(
          connection,
          table,
          fromLsn,
          toLsn,
          position?.commitLsn.isAvailable() === true ? position : null,
          this.options.dataQueryMode,
          signal,
          this.options.streamingFetchSize,
        ));
      }

      const transaction: SqlServerCdcChange[] = [];
      let transactionLsn: string | null = null;
      for await (const change of mergeSqlServerChanges(changeStreams, signal)) {
        if (signal.aborted) return;
        const currentLsn = change.position.commitLsn.toString();
        if (transaction.length > 0 && currentLsn !== transactionLsn) {
          await this.processStreamingChanges(transaction, signal);
          transaction.length = 0;
        }
        if (transaction.length === 0) transactionLsn = currentLsn;
        transaction.push(change);
      }
      if (transaction.length > 0 && !signal.aborted) {
        await this.processStreamingChanges(transaction, signal);
      } else if (!signal.aborted) {
        await wait(250, signal);
      }
    }
  }

  private async processStreamingChanges(changes: readonly SqlServerCdcChange[], signal: AbortSignal): Promise<void> {
    let start = 0;
    while (start < changes.length && !signal.aborted) {
      const first = changes[start];
      if (first === undefined) break;
      const commitLsn = first.position.commitLsn.toString();
      let end = start + 1;
      while (end < changes.length && changes[end]?.position.commitLsn.toString() === commitLsn) end++;
      const transaction = changes.slice(start, end);
      const events = collectSqlServerTransactionEvents(transaction);
      if (events.length > this.options.maxTransactionEvents) {
        throw new ConnectDataError(
          `SQL Server CDC transaction exceeds maxTransactionEvents=${this.options.maxTransactionEvents}`,
        );
      }
      if (events.length > 0) await this.processTransactionEvents(events, signal);
      start = end;
    }
  }

  private async processTransactionEvents(
    events: readonly SqlServerLogicalChangeEvent[],
    signal: AbortSignal,
  ): Promise<void> {
    const firstEvent = events[0]!;
    const transactionId = firstEvent.change.position.commitLsn.toString();
    const perDataCollectionEventCount = new Map<string, number>();
    for (const event of events) {
      const collection = sqlServerTopic(this.options.topicNamingStrategy, event.change.table);
      perDataCollectionEventCount.set(collection, (perDataCollectionEventCount.get(collection) ?? 0) + 1);
    }
    const transactionContext = Object.freeze({
      transactionId,
      totalEventCount: events.length,
      perDataCollectionEventCount,
    });
    const eventContext = Object.freeze({ transactionId, perDataCollectionEventCount });
    const serialsByPosition = new Map<string, number>();
    const collectionOrder = new Map<string, number>();
    let batch: SourceRecord[] = [];
    let firstRecord: SourceRecord | null = null;
    let lastRecord: SourceRecord | null = null;
    let eventOrder = 0;
    const flush = async (): Promise<void> => {
      if (batch.length === 0) return;
      await this.pushBatch(batch, signal);
      batch = [];
    };

    for (const event of events) {
      const { change, operation, before, after } = event;
      const signalEvent = this.isSignalTable(change.table) &&
        (change.operation === 2 || change.operation === 1 &&
          this.options.incrementalSnapshotWatermarkingStrategy === 'insert_delete')
        ? signalFromCdcChange(change, this.options.incrementalSnapshotWatermarkingStrategy)
        : null;
      if (signalEvent !== null) {
        await flush();
        const positionKey = positionIdentity(change.position);
        const serialBase = serialsByPosition.get(positionKey) ??
          (this.position?.compareTo(change.position) === 0 ? this.eventSerialNo : 0);
        const command = parseStandardSignalCommand(signalEvent) ?? undefined;
        await this.serializeSignalOperation(() => this.processSignal(
          signalEvent,
          command,
          offsetFor(change.position, serialBase),
        ));
        if (this.position?.compareTo(change.position) === 0) {
          serialsByPosition.set(positionKey, this.eventSerialNo);
        }
      }

      const positionKey = positionIdentity(change.position);
      const serialBase = serialsByPosition.get(positionKey) ??
        (this.position?.compareTo(change.position) === 0 ? this.eventSerialNo : 0);
      const serial = serialBase + 1;
      serialsByPosition.set(positionKey, serial);
      const baseOffset = offsetFor(change.position, serial);
      const sourceOffset = this.incrementalContext.snapshotRunning
        ? this.incrementalContext.store(baseOffset) as SourceOffset
        : baseOffset;
      const record = this.recordBuilder!.build(
        change.table,
        operation,
        before,
        after,
        change.position,
        change.timestamp,
        undefined,
        serial,
        sourceOffset,
      );
      if (this.position?.compareTo(change.position) === 0 && serial <= this.eventSerialNo) continue;
      this.deduplicateIncrementalWindow(change.table, before, after);

      if (this.options.provideTransactionMetadata) {
        eventOrder++;
        const collection = record.topic ?? '';
        const dataCollectionOrder = (collectionOrder.get(collection) ?? 0) + 1;
        collectionOrder.set(collection, dataCollectionOrder);
        const orderedEventContext = Object.freeze({
          ...eventContext,
          totalEventCount: eventOrder,
        });
        this.recordBuilder!.addTransactionBlock(record, orderedEventContext, dataCollectionOrder);
        if (firstRecord === null) {
          firstRecord = record;
          batch.push(this.recordBuilder!.transactionBoundary(
            'BEGIN',
            transactionContext,
            record.timestamp ?? Date.now(),
            record.sourceOffset,
          ));
        }
        lastRecord = record;
      }

      batch.push(record);
      if (operation === 'd' && this.options.tombstonesOnDelete) batch.push(this.recordBuilder!.tombstone(record));
    }

    if (this.options.provideTransactionMetadata && firstRecord !== null && lastRecord !== null) {
      batch.push(this.recordBuilder!.transactionBoundary(
        'END',
        transactionContext,
        firstRecord.timestamp ?? Date.now(),
        lastRecord.sourceOffset,
      ));
    }
    await flush();
  }

  private serializeSignalOperation(operation: () => Promise<void>): Promise<void> {
    const current = this.signalOperations.then(operation);
    this.signalOperations = current.catch(() => undefined);
    return current;
  }

  private async processSignal(
    signal: DebeziumSignal,
    command?: StandardSignalCommand,
    sourceOffset: SourceOffset | null = this.lastCommittedOffset,
  ): Promise<void> {
    const parsed = command ?? parseStandardSignalCommand(signal) ?? undefined;
    if (parsed === undefined) return;
    if (parsed.action === 'execute-snapshot') {
      if (parsed.type !== 'INCREMENTAL') {
        throw new ConnectDataError('SQL Server signal snapshots support type=INCREMENTAL');
      }
      if (this.options.signalDataCollection === null) {
        throw new ConnectDataError('SQL Server incremental snapshots require signal.data.collection');
      }
      const collections = this.expandSnapshotCollections(parsed.dataCollections);
      if (collections.length === 0) {
        throw new ConnectDataError('The incremental snapshot signal did not match any captured SQL Server tables');
      }
      this.incrementalContext.addDataCollectionNamesToSnapshot(
        signal.id,
        collections,
        parsed.additionalConditions,
        parsed.surrogateKey ?? '',
      );
      this.startPendingIncrementalSnapshot();
      return;
    }
    if (parsed.action === 'stop-snapshot') {
      this.incrementalContext.requestSnapshotStop(parsed.dataCollections);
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

  private startPendingIncrementalSnapshot(): void {
    if (this.incrementalSnapshotRun !== null || !this.incrementalContext.snapshotRunning ||
      this.taskSignal === null || this.taskSignal.aborted || this.finished) return;
    let tracked: Promise<void>;
    tracked = this.runIncrementalSnapshot().catch((error: unknown) => {
      if (!this.taskSignal?.aborted) {
        const failure = asError(error);
        this.queue.fail(failure);
        this.taskContext?.raiseError(failure);
      }
    }).finally(() => {
      if (this.incrementalSnapshotRun === tracked) this.incrementalSnapshotRun = null;
      if (!this.taskSignal?.aborted && this.incrementalContext.snapshotRunning &&
        !this.incrementalContext.snapshotPaused) this.startPendingIncrementalSnapshot();
    });
    this.incrementalSnapshotRun = tracked;
  }

  private async runIncrementalSnapshot(): Promise<void> {
    const signal = this.taskSignal!;
    const connection = new SqlServerConnection(this.options.database, this.options.connection);
    this.incrementalSnapshotConnection = connection;
    try {
      await connection.connect();
      const availableTables = await connection.readCapturedTables(signal);
      const tableById = new Map(availableTables.map((table) => [sqlServerTableId(table).toLowerCase(), table]));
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
        const table = tableById.get(current.identifier.toLowerCase());
        if (table === undefined) {
          throw new ConnectDataError(`Incremental snapshot table '${current.identifier}' is not available in SQL Server CDC`);
        }
        const keyColumns = resolveIncrementalKeyColumns(table, current.surrogateKey);
        this.incrementalWindowCollection = sqlServerTableId(table).toLowerCase();
        this.incrementalWindowTable = table;
        this.incrementalWindowKeyColumns = keyColumns;
        this.incrementalWindow.clear();
        this.incrementalChangedKeys.clear();

        const chunkId = this.incrementalContext.startNewChunk();
        await this.emitSnapshotWatermark(chunkId + '-open', 'snapshot-window-open', current, connection, signal);
        if (signal.aborted || this.finished) return;

        let maximumKey = this.incrementalContext.maximumKey;
        if (maximumKey === null) {
          maximumKey = await connection.readIncrementalSnapshotMaximumKey(
            table,
            keyColumns,
            current.additionalCondition,
            signal,
            this.options.incrementalSnapshotOptionRecompile,
          );
          if (maximumKey === null) {
            await this.emitSnapshotWatermark(chunkId + '-close', 'snapshot-window-close', current, connection, signal);
            this.completeCurrentSnapshotCollection();
            continue;
          }
          this.incrementalContext.setMaximumKey(maximumKey);
          try {
            this.incrementalContext.setTotalRows(await connection.readIncrementalSnapshotRowCount(
              table,
              keyColumns,
              current.additionalCondition,
              maximumKey,
              signal,
              this.options.incrementalSnapshotOptionRecompile,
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
          this.options.incrementalSnapshotOptionRecompile,
        );
        for (const row of rows) {
          const key = keyColumns.map((column) => lookupRowValue(row, column));
          if (key.some((value) => value === undefined || value === null)) {
            throw new ConnectDataError(`Incremental snapshot row from '${current.identifier}' is missing a key value`);
          }
          const serialized = serializeSqlServerKey(key);
          if (!this.incrementalChangedKeys.has(serialized)) this.incrementalWindow.set(serialized, row);
        }
        const lastRow = rows.at(-1);
        const lastKey = lastRow === undefined ? null : keyColumns.map((column) => lookupRowValue(lastRow, column));
        if (lastKey !== null) this.incrementalContext.nextChunkPosition(lastKey);
        await this.emitSnapshotWatermark(chunkId + '-close', 'snapshot-window-close', current, connection, signal);
        if (signal.aborted || this.finished) return;
        if (rows.length < this.options.incrementalSnapshotChunkSize ||
          lastKey !== null && serializeSqlServerKey(lastKey) === serializeSqlServerKey(maximumKey)) {
          this.completeCurrentSnapshotCollection();
        }
      }
      if (!this.incrementalContext.snapshotRunning) this.incrementalContext.unsetCorrelationId();
    } finally {
      if (this.incrementalSnapshotConnection === connection) this.incrementalSnapshotConnection = null;
      await connection.close().catch(() => undefined);
    }
  }

  private async emitSnapshotWatermark(
    id: string,
    type: 'snapshot-window-open' | 'snapshot-window-close',
    current: NonNullable<IncrementalSnapshotContext<string>['currentDataCollection']>,
    connection: SqlServerConnection,
    signal: AbortSignal,
  ): Promise<void> {
    const collection = this.options.signalDataCollection;
    if (collection === null) throw new ConnectDataError('SQL Server incremental snapshots require signal.data.collection');
    const waitForEvent = this.waitForWatermark(id, signal);
    try {
      if (type === 'snapshot-window-close' && this.options.incrementalSnapshotWatermarkingStrategy === 'insert_delete') {
        await connection.deleteSignal(collection, id.slice(0, -'-close'.length) + '-open', signal);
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
    return new Promise<void>((resolve) => {
      let settled = false;
      const complete = (): void => {
        if (settled) return;
        settled = true;
        signal.removeEventListener('abort', complete);
        this.watermarkWaiters.delete(id);
        resolve();
      };
      this.watermarkWaiters.set(id, complete);
      signal.addEventListener('abort', complete, { once: true });
      if (signal.aborted) complete();
    });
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
    const table = this.incrementalWindowTable;
    const position = sourceOffset === null ? this.position : loadSqlServerOffset(sourceOffset);
    let serial = position !== null && this.position?.compareTo(position) === 0 ? this.eventSerialNo : 0;
    if (table !== null && position !== null) {
      let batch: SourceRecord[] = [];
      for (const snapshotRow of this.incrementalWindow.values()) {
        const key = this.incrementalWindowKeyColumns.map((column) => lookupRowValue(snapshotRow, column));
        this.incrementalContext.sendEvent(key);
        serial++;
        const baseOffset = offsetFor(position, serial, 'incremental');
        const recordOffset = this.incrementalContext.snapshotRunning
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
          serial,
          recordOffset,
        ));
        if (batch.length >= this.options.incrementalSnapshotChunkSize) {
          await this.pushBatch(batch, this.taskSignal!);
          batch = [];
        }
      }
      if (batch.length > 0) await this.pushBatch(batch, this.taskSignal!);
    }
    this.incrementalWindow.clear();
    this.incrementalChangedKeys.clear();
    this.incrementalWindowCollection = null;
    this.incrementalWindowTable = null;
    this.incrementalWindowKeyColumns = Object.freeze([]);
    this.incrementalWindowSignalMetadata = null;
    this.watermarkWaiters.get(id)?.();
  }

  private deduplicateIncrementalWindow(
    table: SqlServerCapturedTable,
    before: Readonly<Record<string, unknown>> | null,
    after: Readonly<Record<string, unknown>> | null,
  ): void {
    if (!this.incrementalContext.deduplicationNeeded ||
      this.incrementalWindowCollection !== sqlServerTableId(table).toLowerCase() ||
      this.incrementalWindowKeyColumns.length === 0) return;
    for (const row of [before, after]) {
      if (row === null) continue;
      const key = this.incrementalWindowKeyColumns.map((column) => lookupRowValue(row, column));
      if (key.some((value) => value === undefined || value === null)) continue;
      const serialized = serializeSqlServerKey(key);
      this.incrementalChangedKeys.add(serialized);
      this.incrementalWindow.delete(serialized);
    }
  }

  private expandSnapshotCollections(patterns: readonly string[]): readonly string[] {
    const matched = new Set<string>();
    for (const pattern of patterns) {
      let compiled: RegExp;
      try {
        compiled = new RegExp(`^(?:${pattern})$`, 'i');
      } catch (error) {
        throw new ConnectDataError(`Invalid incremental snapshot data-collection pattern '${pattern}'`, { cause: error });
      }
      for (const table of this.tables) {
        if (this.isSignalTable(table)) continue;
        const identifier = sqlServerTableId(table);
        if (compiled.test(identifier)) matched.add(identifier);
      }
    }
    return Object.freeze([...matched]);
  }

  private applySnapshotStopRequests(): void {
    for (const pattern of this.incrementalContext.getDataCollectionsToStop()) {
      let compiled: RegExp;
      try {
        compiled = new RegExp(`^(?:${pattern})$`, 'i');
      } catch (error) {
        throw new ConnectDataError(`Invalid incremental snapshot stop pattern '${pattern}'`, { cause: error });
      }
      const current = this.incrementalContext.currentDataCollection;
      if (current !== null && compiled.test(current.identifier)) this.incrementalContext.nextDataCollection();
      for (const collection of this.incrementalContext.getDataCollections()) {
        if (compiled.test(collection.identifier)) this.incrementalContext.removeDataCollectionFromSnapshot(collection.identifier);
      }
    }
    if (!this.incrementalContext.snapshotRunning) this.incrementalContext.unsetCorrelationId();
  }

  private completeCurrentSnapshotCollection(): void {
    this.incrementalContext.nextDataCollection();
    if (!this.incrementalContext.snapshotRunning) this.incrementalContext.unsetCorrelationId();
  }

  private isSignalTable(table: SqlServerCapturedTable): boolean {
    const signal = this.options.signalDataCollection;
    return signal !== null && signal.database.toLowerCase() === table.database.toLowerCase() &&
      signal.schema.toLowerCase() === table.schema.toLowerCase() && signal.table.toLowerCase() === table.name.toLowerCase();
  }

  private shouldSnapshot(offset: SourceOffset | null, savedPositionAvailable: boolean | null): boolean {
    const snapshotInProgress = offset?.snapshot !== undefined && offset.snapshot_completed !== true;
    if (this.options.snapshotMode === 'when_needed' || this.options.snapshotMode === 'when_needed_no_data') {
      return this.options.snapshotter.shouldSnapshotData(offset !== null, snapshotInProgress) ||
        savedPositionAvailable === false;
    }
    return this.options.snapshotter.shouldSnapshotData(offset !== null, snapshotInProgress);
  }

  private async isSavedPositionAvailable(position: TxLogPosition, signal: AbortSignal): Promise<boolean> {
    if (!position.commitLsn.isAvailable()) return false;
    for (const table of this.tables) {
      const minimum = await this.connection!.readMinLsn(table.captureInstance, signal);
      if (!minimum.isAvailable() || position.commitLsn.compareTo(minimum) < 0) return false;
    }
    return true;
  }

  private includesTable(table: SqlServerCapturedTable): boolean {
    if (this.isSignalTable(table)) return true;
    const name = `${table.database}.${table.schema}.${table.name}`;
    if (this.options.tableInclude !== null && !this.options.tableInclude.some((pattern) => pattern.test(name))) return false;
    return this.options.tableExclude === null || !this.options.tableExclude.some((pattern) => pattern.test(name));
  }

  private async pushBatch(records: readonly SourceRecord[], signal: AbortSignal): Promise<void> {
    const pushed = await this.queue.push(records, signal);
    if (!pushed && !signal.aborted) throw new ConnectDataError('SQL Server source record queue closed before delivery');
  }

  private async advancePastSnapshot(signal: AbortSignal): Promise<void> {
    const commitLsn = this.position?.commitLsn;
    if (commitLsn === undefined || !commitLsn.isAvailable()) return;
    const nextLsn = await this.connection!.incrementLsn(commitLsn, signal);
    this.position = snapshotPosition(nextLsn);
    this.eventSerialNo = 0;
  }
}

interface PendingRecordBatch {
  readonly records: readonly SourceRecord[];
  readonly processed: Set<SourceRecord>;
  readonly resolve: () => void;
  readonly reject: (error: unknown) => void;
  settled: boolean;
}

class SqlServerRecordQueue {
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
    this.pending.push({ records: Object.freeze([...records]), processed: new Set(), resolve, reject, settled: false });
    this.wakeReaders();
    await written;
    return true;
  }

  async take(signal: AbortSignal): Promise<readonly SourceRecord[] | null> {
    if (this.active !== null) throw new ConnectDataError('SQL Server source task polled before committing its previous batch');
    while (this.pending.length === 0 && !this.finished && !this.closed) {
      if (this.failure !== null) throw this.failure;
      if (signal.aborted) throw signal.reason ?? new Error('SQL Server source task stopped');
      await this.waitForBatch(signal);
    }
    if (this.failure !== null) throw this.failure;
    if (signal.aborted) throw signal.reason ?? new Error('SQL Server source task stopped');
    const batch = this.pending.shift();
    if (batch === undefined) return null;
    this.active = batch;
    this.wakeSpaceWaiters();
    return batch.records;
  }

  markProcessed(record: SourceRecord): void {
    const batch = this.active;
    if (batch === null || !batch.records.includes(record)) {
      throw new ConnectDataError('SQL Server source task received a commit for a record outside the active batch');
    }
    if (batch.processed.has(record)) throw new ConnectDataError('SQL Server source task record was committed more than once');
    batch.processed.add(record);
  }

  commitActiveBatch(): void {
    const batch = this.active;
    if (batch === null) throw new ConnectDataError('SQL Server source task has no active record batch to commit');
    if (batch.processed.size !== batch.records.length) {
      throw new ConnectDataError(`SQL Server source task committed ${batch.processed.size} of ${batch.records.length} records`);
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
      const onWake = (): void => {
        finish();
        resolve();
      };
      const onAbort = (): void => {
        finish();
        reject(signal.reason ?? new Error('SQL Server source task stopped'));
      };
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
      const onWake = (): void => {
        finish();
        resolve();
      };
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

function compareChanges(left: SqlServerCdcChange, right: SqlServerCdcChange): number {
  const comparison = left.position.compareTo(right.position);
  if (comparison !== 0) return comparison;
  if (left.operation !== right.operation) return left.operation - right.operation;
  const leftTable = `${left.table.database}.${left.table.schema}.${left.table.name}`;
  const rightTable = `${right.table.database}.${right.table.schema}.${right.table.name}`;
  return leftTable < rightTable ? -1 : leftTable > rightTable ? 1 : 0;
}

async function* readSqlServerTableChanges(
  connection: SqlServerConnection,
  table: SqlServerCapturedTable,
  fromLsn: Lsn,
  toLsn: Lsn,
  startPosition: TxLogPosition | null,
  mode: 'direct' | 'function',
  signal: AbortSignal,
  fetchSize: number,
): AsyncGenerator<SqlServerCdcChange, void, void> {
  let position = startPosition;
  while (!signal.aborted) {
    const page = await connection.readChanges(table, fromLsn, toLsn, position, mode, signal, fetchSize);
    if (page.length === 0) return;
    for (const change of page) yield change;
    if (fetchSize === 0 || page.length < fetchSize) return;
    position = page[page.length - 1]!.position;
  }
}

async function* mergeSqlServerChanges(
  streams: readonly AsyncGenerator<SqlServerCdcChange, void, void>[],
  signal: AbortSignal,
): AsyncGenerator<SqlServerCdcChange, void, void> {
  const iterators = streams.map((stream) => stream[Symbol.asyncIterator]());
  try {
    const current = await Promise.all(iterators.map((iterator) => iterator.next()));
    while (!signal.aborted) {
      let smallest = -1;
      for (let index = 0; index < current.length; index++) {
        const candidate = current[index]!;
        if (candidate.done) continue;
        if (smallest < 0) {
          smallest = index;
          continue;
        }
        const previous = current[smallest]!;
        if (previous.done || compareChanges(candidate.value, previous.value) < 0) smallest = index;
      }
      if (smallest < 0) return;
      const selected = current[smallest]!;
      if (selected.done) return;
      yield selected.value;
      current[smallest] = await iterators[smallest]!.next();
    }
  } finally {
    await Promise.all(iterators.map(async (iterator) => {
      await iterator.return?.();
    }));
  }
}

function collectSqlServerTransactionEvents(
  changes: readonly SqlServerCdcChange[],
): readonly SqlServerLogicalChangeEvent[] {
  const pendingUpdates = new Map<string, SqlServerCdcChange>();
  const events: SqlServerLogicalChangeEvent[] = [];
  for (const change of changes) {
    if (change.operation === 3) {
      pendingUpdates.set(updateKey(change), change);
      continue;
    }
    switch (change.operation) {
      case 1:
        events.push(Object.freeze({ change, operation: 'd', before: change.row, after: null }));
        break;
      case 2:
        events.push(Object.freeze({ change, operation: 'c', before: null, after: change.row }));
        break;
      case 4: {
        const before = pendingUpdates.get(updateKey(change));
        pendingUpdates.delete(updateKey(change));
        events.push(Object.freeze({ change, operation: 'u', before: before?.row ?? null, after: change.row }));
        break;
      }
      default:
        throw new ConnectDataError(`SQL Server CDC returned unsupported operation ${change.operation}`);
    }
  }
  return Object.freeze(events);
}

function sqlServerTopic(
  topicNamingStrategy: NormalizedSqlServerConnectorOptions['topicNamingStrategy'],
  table: SqlServerCapturedTable,
): string {
  return topicNamingStrategy.dataChangeTopic(dataCollectionId({
    identifier: `${table.database}.${table.schema}.${table.name}`,
    catalog: table.database,
    schema: table.schema,
    table: table.name,
  }));
}

function signalFromCdcChange(
  change: SqlServerCdcChange,
  strategy: 'insert_insert' | 'insert_delete',
): DebeziumSignal | null {
  const row = change.row;
  if (change.operation === 2) {
    const id = signalValueAsString(lookupRowValue(row, 'id'));
    const type = signalValueAsString(lookupRowValue(row, 'type'));
    if (id === null || id.length === 0 || type === null || type.length === 0) return null;
    const data = signalValueAsString(lookupRowValue(row, 'data')) ?? '{}';
    return Object.freeze({ id, type, data });
  }
  if (change.operation !== 1 || strategy !== 'insert_delete') return null;
  const id = signalValueAsString(lookupRowValue(row, 'id'));
  if (id === null || !id.endsWith('-open')) return null;
  const type = signalValueAsString(lookupRowValue(row, 'type'));
  if (type !== 'snapshot-window-open') return null;
  const data = signalValueAsString(lookupRowValue(row, 'data')) ?? '{}';
  return Object.freeze({
    id: `${id.slice(0, -'-open'.length)}-close`,
    type: 'snapshot-window-close',
    data,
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

function sqlServerTableId(table: SqlServerCapturedTable): string {
  return `${table.database}.${table.schema}.${table.name}`;
}

function resolveIncrementalKeyColumns(
  table: SqlServerCapturedTable,
  surrogateKey: string,
): readonly string[] {
  const requestedColumns = surrogateKey.trim().length === 0
    ? table.primaryKey
    : surrogateKey.split(',').map((name) => name.trim()).filter((name) => name.length > 0);
  if (requestedColumns.length === 0) {
    throw new ConnectDataError(`SQL Server incremental snapshots require a primary or surrogate key for '${sqlServerTableId(table)}'`);
  }
  const columnsByLowerName = new Map(table.columns.map((column) => [column.name.toLowerCase(), column.name]));
  const keyColumns = requestedColumns.map((name) => {
    const actualName = columnsByLowerName.get(name.toLowerCase());
    if (actualName === undefined) {
      throw new ConnectDataError(`Incremental snapshot key column '${name}' is not present in '${sqlServerTableId(table)}'`);
    }
    return actualName;
  });
  return Object.freeze([...keyColumns]);
}

function serializeSqlServerKey(values: readonly unknown[]): string {
  return JSON.stringify(values.map(encodeSqlServerKeyValue));
}

function createSqlServerIncrementalSnapshotContext(
  offset?: SourceOffset,
): IncrementalSnapshotContext<string> {
  const options = {
    encodeKeys: encodeSqlServerSnapshotKeys,
    decodeKeys: decodeSqlServerSnapshotKeys,
    cloneKeys: (keys: readonly unknown[] | null): readonly unknown[] | null =>
      keys === null ? null : decodeSqlServerSnapshotKeys(encodeSqlServerSnapshotKeys(keys)),
  };
  return offset === undefined
    ? new IncrementalSnapshotContext(options)
    : IncrementalSnapshotContext.load(offset, options);
}

function encodeSqlServerSnapshotKeys(keys: readonly unknown[] | null): string {
  return JSON.stringify(keys === null ? null : keys.map(encodeSqlServerKeyValue));
}

function decodeSqlServerSnapshotKeys(value: string): readonly unknown[] | null {
  let parsed: unknown;
  try {
    parsed = JSON.parse(value) as unknown;
  } catch (error) {
    if (/^aced0005/i.test(value)) return decodeJavaSerializedKeyArray(value);
    throw new ConnectDataError('SQL Server incremental snapshot key contains invalid JSON', { cause: error });
  }
  if (parsed === null) return null;
  if (!Array.isArray(parsed)) throw new ConnectDataError('SQL Server incremental snapshot key must be an array or null');
  return Object.freeze(parsed.map(decodeSqlServerKeyValue));
}

function encodeSqlServerKeyValue(value: unknown): unknown {
  if (typeof value === 'bigint') return { $sqlserver: 'bigint', value: value.toString() };
  if (value instanceof Date) return { $sqlserver: 'date', value: value.toISOString() };
  if (value instanceof Uint8Array) return { $sqlserver: 'bytes', value: Buffer.from(value).toString('base64') };
  if (Array.isArray(value)) return value.map(encodeSqlServerKeyValue);
  if (typeof value === 'object' && value !== null) {
    const encoded: Record<string, unknown> = {};
    for (const name of Object.keys(value).sort()) {
      encoded[name] = encodeSqlServerKeyValue((value as Record<string, unknown>)[name]);
    }
    return encoded;
  }
  return value;
}

function decodeSqlServerKeyValue(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(decodeSqlServerKeyValue);
  if (typeof value !== 'object' || value === null) return value;
  const entry = value as Record<string, unknown>;
  if (entry.$sqlserver === 'bigint' && typeof entry.value === 'string') return BigInt(entry.value);
  if (entry.$sqlserver === 'date' && typeof entry.value === 'string') return new Date(entry.value);
  if (entry.$sqlserver === 'bytes' && typeof entry.value === 'string') return Buffer.from(entry.value, 'base64');
  const decoded: Record<string, unknown> = {};
  for (const [name, nested] of Object.entries(entry)) decoded[name] = decodeSqlServerKeyValue(nested);
  return decoded;
}

function updateKey(change: SqlServerCdcChange): string {
  return `${change.position.commitLsn}:${change.position.commandId ?? -1}:${change.position.inTxLsn}`;
}

function positionIdentity(position: TxLogPosition): string {
  return `${position.commitLsn}:${position.commandId ?? -1}:${position.inTxLsn}`;
}

function safeOffsetInteger(value: unknown): number | null {
  if (typeof value === 'number') return Number.isSafeInteger(value) ? value : null;
  if (typeof value === 'bigint' && value >= BigInt(Number.MIN_SAFE_INTEGER) && value <= BigInt(Number.MAX_SAFE_INTEGER)) {
    return Number(value);
  }
  return null;
}

interface SqlServerLogicalChangeEvent {
  readonly change: SqlServerCdcChange;
  readonly operation: 'c' | 'u' | 'd';
  readonly before: Readonly<Record<string, unknown>> | null;
  readonly after: Readonly<Record<string, unknown>> | null;
}

function snapshotPosition(lsn: Lsn): TxLogPosition {
  return TxLogPosition.valueOf(lsn, Lsn.NULL, 0, -1);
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

function asError(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error), { cause: error });
}

function restoreSqlServerSchemaHistory(
  records: readonly SchemaHistoryRecord[],
  offset: SourceOffset,
  discoveredTables: readonly SqlServerCapturedTable[],
  database: string,
): readonly SqlServerCapturedTable[] {
  const liveTables = new Map(discoveredTables.map((table) => [sqlServerTableHistoryKey(table.database, table.schema, table.name), table]));
  let appliedHistory = false;
  for (const record of records) {
    if (!sqlServerSchemaHistoryPositionAtOrBefore(record.position, offset)) continue;
    for (const change of record.tableChanges ?? []) {
      if (change.previousId !== undefined) {
        const previous = sqlServerHistoryIdParts(change.previousId, database);
        liveTables.delete(sqlServerTableHistoryKey(previous.database, previous.schema, previous.name));
      }
      const parts = sqlServerHistoryIdParts(change.id, database);
      const key = sqlServerTableHistoryKey(parts.database, parts.schema, parts.name);
      if (change.type === 'DROP') {
        liveTables.delete(key);
        appliedHistory = true;
      } else if (change.table !== undefined) {
        const current = liveTables.get(key);
        if (current === undefined) continue;
        liveTables.set(key, sqlServerCapturedTableFromHistory(change, current));
        appliedHistory = true;
      }
    }
  }
  return appliedHistory ? Object.freeze([...liveTables.values()]) : discoveredTables;
}

function sqlServerSchemaHistoryPositionAtOrBefore(recorded: SourceOffset, desired: SourceOffset): boolean {
  const recordedPosition = loadSqlServerOffset(recorded);
  const desiredPosition = loadSqlServerOffset(desired);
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
  return (safeOffsetInteger(recorded.event_serial_no) ?? 0) <=
    (safeOffsetInteger(desired.event_serial_no) ?? Number.MAX_SAFE_INTEGER);
}

function sqlServerHistoryIdParts(identifier: string, defaultDatabase: string): {
  readonly database: string;
  readonly schema: string;
  readonly name: string;
} {
  const parts = parseSchemaHistoryTableIdParts(identifier);
  return parts.length >= 3
    ? Object.freeze({ database: parts[parts.length - 3]!, schema: parts[parts.length - 2]!, name: parts[parts.length - 1]! })
    : Object.freeze({ database: defaultDatabase, schema: parts[parts.length - 2]!, name: parts[parts.length - 1]! });
}

function sqlServerTableHistoryKey(database: string, schema: string, name: string): string {
  return `${database}.${schema}.${name}`;
}

function sqlServerCapturedTableFromHistory(
  change: SchemaHistoryTableChange,
  current: SqlServerCapturedTable,
): SqlServerCapturedTable {
  const history = change.table;
  if (history === undefined) return current;
  const columns = history.columns.map((column) => {
    const existing = current.columns.find((candidate) => candidate.name === column.name);
    const typeName = column.typeName.toLowerCase();
    const expressionLength = /\(\s*(max|\d+)(?:\s*,\s*\d+)?\s*\)/i.exec(column.typeExpression ?? '');
    const expressionMax = expressionLength?.[1]?.toLowerCase() === 'max';
    const expressedLength = expressionLength?.[1] !== undefined && !expressionMax
      ? Number(expressionLength[1])
      : null;
    const columnLength = column.length ?? expressedLength;
    let maxLength = existing?.maxLength ?? 0;
    if (['char', 'varchar', 'binary', 'varbinary'].includes(typeName)) {
      maxLength = expressionMax ? -1 : columnLength ?? 0;
    } else if (['nchar', 'nvarchar'].includes(typeName)) {
      maxLength = expressionMax ? -1 : columnLength === null ? 0 : columnLength * 2;
    }
    const scaledType = ['decimal', 'numeric', 'money', 'smallmoney', 'time', 'datetime2', 'datetimeoffset'].includes(typeName);
    const primaryKeyOrdinal = history.primaryKeyColumnNames.indexOf(column.name);
    return Object.freeze({
      name: column.name,
      typeName: column.typeName,
      maxLength,
      precision: scaledType ? column.length ?? existing?.precision ?? 0 : existing?.precision ?? 0,
      scale: column.scale ?? existing?.scale ?? 0,
      nullable: column.optional ?? true,
      computed: column.generated ?? existing?.computed ?? false,
      keyOrdinal: primaryKeyOrdinal < 0 ? null : primaryKeyOrdinal + 1,
      ...(typeof column.nativeType === 'number'
        ? { nativeType: column.nativeType }
        : existing?.nativeType === undefined ? {} : { nativeType: existing.nativeType }),
      identity: column.autoIncremented ?? existing?.identity ?? false,
      defaultValueExpression: column.defaultValueExpression ?? existing?.defaultValueExpression ?? null,
      comment: column.comment ?? existing?.comment ?? null,
    });
  });
  return Object.freeze({
    ...current,
    columns: Object.freeze(columns),
    primaryKey: Object.freeze([...history.primaryKeyColumnNames]),
    comment: history.comment ?? current.comment ?? null,
  });
}
