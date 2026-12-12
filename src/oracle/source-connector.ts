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
import { SourceRecord } from '../connect/record.js';
import { IncrementalSnapshotContext } from '../connect/incremental-snapshot.js';
import { decodeJavaSerializedKeyArray } from '../connect/java-object-serialization.js';
import { parseStandardSignalCommand, type DebeziumSignal, type StandardSignalCommand } from '../connect/signals.js';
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
import { OracleConnection, type OracleCapturedTable, type OracleLogMinerChange } from './connection.js';
import { OracleOlrClient, type OracleOlrEvent, type OracleOlrPayload } from './olr-client.js';
import {
  OracleRecordBuilder,
  oracleOffsetFor,
  oraclePendingTransactionsFromOffset,
  oraclePositionFromOffset,
  type OracleRecordPositionData,
} from './records.js';
import { Scn } from './scn.js';
import { ColumnMappers } from '../relational/column-mappers.js';
import { CustomConverterFactoryRegistry, CustomConverterRegistry } from '../relational/custom-converters.js';
import { dataCollectionId } from '../relational/topic-naming-strategy.js';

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
    return '0.1.0';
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
  private readonly pendingTransactions = new Map<string, Scn>();
  private incrementalContext = createOracleIncrementalSnapshotContext('');
  private readonly incrementalWindow = new Map<string, Readonly<Record<string, unknown>>>();
  private readonly incrementalChangedKeys = new Set<string>();
  private incrementalWindowCollection: string | null = null;
  private incrementalWindowTable: OracleCapturedTable | null = null;
  private incrementalWindowKeyColumns: readonly string[] = Object.freeze([]);
  private incrementalWindowSignalMetadata: Readonly<Record<string, string>> | null = null;
  private readonly watermarkWaiters = new Map<string, () => void>();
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
      this.snapshotScn = validOffsetScn(savedOffset?.snapshot_scn);
      for (const [transactionId, startScn] of oraclePendingTransactionsFromOffset(savedOffset)) {
        this.pendingTransactions.set(transactionId, startScn);
      }
      if (this.options.signalDataCollection !== null && !this.tables.some((table) => this.isSignalTable(table))) {
        throw new ConnectDataError(
          `Oracle signal data collection '${this.options.signalDataCollection.identifier}' was not found`,
        );
      }

      if (!this.options.snapshotter.shouldStream() && savedOffset?.snapshot_completed === true) {
        this.finished = true;
        this.queue.finish();
        await this.connection.close();
        await this.options.schemaHistoryStore.close?.();
        return;
      }
      const savedPositionAvailable = this.options.snapshotMode === 'when_needed' && savedOffset !== null
        ? this.position !== null && await this.isSavedPositionAvailable(this.position, signal)
        : null;
      const snapshotData = this.shouldSnapshot(savedOffset, savedPositionAvailable);
      const snapshotSchema = this.options.snapshotter.shouldSnapshotSchema(
        savedOffset !== null,
        savedOffset?.snapshot !== undefined && savedOffset.snapshot_completed !== true,
      );
      if (snapshotData || snapshotSchema) {
        const snapshotState = await this.connection.readSnapshotState(signal);
        this.position = snapshotState.scn;
        this.snapshotScn = snapshotState.scn;
        this.replacePendingTransactions(snapshotState.pendingTransactions);
        this.runOperation = this.runPipeline(snapshotState.scn, signal, snapshotData, snapshotSchema);
      } else if (!this.options.snapshotter.shouldStream()) {
        this.finished = true;
        this.queue.finish();
        await this.connection.close();
        await this.options.schemaHistoryStore.close?.();
        return;
      } else if (this.options.snapshotMode === 'recovery') {
        const startState = await this.connection.readSnapshotState(signal);
        this.position = startState.scn;
        this.snapshotScn = startState.scn;
        this.replacePendingTransactions(startState.pendingTransactions);
        this.runOperation = this.runPipeline(null, signal);
      } else {
        if (this.position === null) {
          const startState = await this.connection.readSnapshotState(signal);
          this.position = startState.scn;
          this.snapshotScn = startState.scn;
          this.replacePendingTransactions(startState.pendingTransactions);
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
    const position = oraclePositionFromOffset(record.sourceOffset);
    if (position !== null) this.position = position;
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
    const position = snapshotPosition(snapshotScn, this.pendingTransactions);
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
    if (this.options.connectionAdapter === 'OLR') {
      await this.runOlrStreaming(signal);
      return;
    }
    const connection = this.connection!;
    while (!signal.aborted) {
      if (this.tables.length === 0) {
        await wait(this.options.logMiningPollIntervalMs, signal);
        continue;
      }
      const currentScn = await connection.readCurrentScn(signal);
      const fromScn = this.position ?? Scn.NULL;
      if (currentScn.compareTo(fromScn) <= 0) {
        await wait(this.options.logMiningPollIntervalMs, signal);
        continue;
      }
      const activeTransactions = await connection.readActiveTransactions(signal);
      const activeTransactionIds = new Set(activeTransactions.map((transaction) => transaction.transactionId));
      for (const transaction of activeTransactions) {
        if (this.snapshotScn !== null && transaction.startScn.compareTo(this.snapshotScn) <= 0 &&
          !this.pendingTransactions.has(transaction.transactionId)) continue;
        this.pendingTransactions.set(transaction.transactionId, transaction.startScn);
      }
      let miningStartScn = fromScn;
      for (const startScn of this.pendingTransactions.values()) {
        if (startScn.compareTo(currentScn) > 0) continue;
        const transactionStart = startScn.subtract(Scn.ONE);
        if (transactionStart.compareTo(miningStartScn) < 0) miningStartScn = transactionStart;
      }
      const oldestAvailableScn = await connection.readFirstAvailableScn(signal);
      if (oldestAvailableScn.isAvailable() && miningStartScn.isAvailable() &&
        oldestAvailableScn.compareTo(miningStartScn.add(Scn.ONE)) > 0) {
        throw new ConnectDataError(
          `Oracle redo retention starts at SCN ${oldestAvailableScn}, after the required mining SCN ${miningStartScn}`,
        );
      }
      const changes = await connection.readLogMinerChanges(miningStartScn, fromScn, currentScn, signal);
      const groups = groupTransactions(changes);
      for (const group of groups) {
        if (signal.aborted) return;
        this.pendingTransactions.delete(group.transactionId);
        await this.recordsForTransaction(group, signal);
      }
      for (const [transactionId, startScn] of this.pendingTransactions) {
        if (startScn.compareTo(currentScn) <= 0 && !activeTransactionIds.has(transactionId)) {
          this.pendingTransactions.delete(transactionId);
        }
      }
      if (groups.length === 0) await wait(this.options.logMiningPollIntervalMs, signal);
    }
  }

  private async runOlrStreaming(signal: AbortSignal): Promise<void> {
    const settings = this.options.openLogReplicator;
    if (settings === null) throw new ConnectDataError('Oracle OLR settings were not configured');
    const client = new OracleOlrClient(settings.host, settings.port, settings.source);
    this.olrClient = client;
    const savedOffset = this.lastCommittedOffset;
    const startScn = validOffsetScn(savedOffset?.scn) ?? this.position ?? await this.connection!.readCurrentScn(signal);
    const replayIndex = offsetIndex(savedOffset?.scn_idx);
    const replayTransactionId = typeof savedOffset?.txId === 'string' ? savedOffset.txId : null;
    let replayScn = replayIndex === null ? null : startScn;
    let pendingScn = startScn;
    const transactions = new Map<string, {
      readonly startScn: Scn;
      readonly startTimestamp: Date | null;
      readonly changes: OracleLogMinerChange[];
    }>();
    try {
      await client.connect(startScn, replayIndex === null ? null : 0n, signal);
      while (!signal.aborted && client.isConnected()) {
        const event = await client.readEvent(signal);
        if (event === null) continue;
        if (replayScn !== null && replayIndex !== null) {
          const comparison = event.checkpointScn.compareTo(replayScn);
          if (comparison < 0 || (comparison === 0 && event.transactionId === replayTransactionId &&
            event.checkpointIndex <= replayIndex)) continue;
          if (comparison > 0) {
            replayScn = null;
          }
        }
        pendingScn = event.checkpointScn;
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
          if (transaction.changes.length >= this.options.maxTransactionEvents) {
            throw new ConnectDataError(
              `Oracle transaction ${transactionId} exceeds maxTransactionEvents=${this.options.maxTransactionEvents}`,
            );
          }
          transaction.changes.push(olrChange(
            event,
            payload,
            transaction.startScn,
            transaction.startTimestamp,
            transaction.changes.length,
          ));
        }
        this.position = pendingScn;
      }
      if (!signal.aborted) throw new SourceError('Oracle OLR streaming connection closed');
    } finally {
      await client.disconnect();
      if (this.olrClient === client) this.olrClient = null;
    }
  }

  private async recordsForTransaction(group: OracleTransactionChanges, signal: AbortSignal): Promise<void> {
    if (group.changes.length > this.options.maxTransactionEvents) {
      throw new ConnectDataError(
        `Oracle transaction ${group.transactionId} exceeds maxTransactionEvents=${this.options.maxTransactionEvents}`,
      );
    }
    const tableByName = new Map(this.tables.map((table) => [`${table.schema}.${table.name}`, table]));
    const historyTableByName = new Map(this.historyTables.map((table) => [`${table.schema}.${table.name}`, table]));
    const schemaRecords: SourceRecord[] = [];
    const events: OracleLogicalChangeEvent[] = [];
    for (const change of group.changes) {
      if (change.operation === 5) {
        const ddlTable = parseOracleTableDdl(change.redoSql, change.schema);
        if (ddlTable === null) continue;
        const schema = ddlTable.schema ?? change.schema;
        const tableName = ddlTable.name ?? change.table;
        if (schema === null || tableName === null) continue;
        const changeType = ddlTable.type;
        const tableId = `${schema}.${tableName}`;
        let table = tableByName.get(tableId);
        let historyTable = historyTableByName.get(tableId);
        if (changeType === 'CREATE' || changeType === 'ALTER') {
          this.historyTables = await this.connection!.readTables(
            signal,
            !this.options.schemaHistoryStoreOnlyCapturedTablesDdl,
          );
          this.tables = Object.freeze(this.historyTables.filter((capturedTable) =>
            this.connection!.isIncludedTable(capturedTable.schema, capturedTable.name)));
          historyTableByName.clear();
          for (const capturedTable of this.historyTables) {
            historyTableByName.set(`${capturedTable.schema}.${capturedTable.name}`, capturedTable);
          }
          tableByName.clear();
          for (const capturedTable of this.tables) tableByName.set(`${capturedTable.schema}.${capturedTable.name}`, capturedTable);
          if (ddlTable.renamedName !== null) {
            const renamedSchema = ddlTable.renamedSchema ?? schema;
            table = tableByName.get(`${renamedSchema}.${ddlTable.renamedName}`);
            historyTable = historyTableByName.get(`${renamedSchema}.${ddlTable.renamedName}`);
            this.recordBuilder!.invalidateTableSchema(renamedSchema, ddlTable.renamedName);
          } else {
            table = tableByName.get(tableId);
            historyTable = historyTableByName.get(tableId);
          }
          this.recordBuilder!.invalidateTableSchema(schema, tableName);
        }
        const position: OracleRecordPositionData = Object.freeze({
          eventScn: change.scn,
          startScn: change.startScn,
          commitScn: change.commitScn,
          ...(this.options.connectionAdapter === 'OLR' ? {
            adapter: 'OLR' as const,
            offsetScn: change.commitScn,
            ...(change.scnIndex === undefined ? {} : { scnIndex: change.scnIndex }),
          } : {}),
          snapshotScn: this.snapshotScn,
          transactionId: change.transactionId,
          sequence: change.sequence,
          rowId: null,
          redoSql: change.redoSql,
          username: change.username,
          startTimestamp: change.startTimestamp,
          commitTimestamp: change.commitTimestamp,
          pendingTransactions: this.pendingTransactions,
        });
        const historyScopeIncludesChange = !this.options.schemaHistoryStoreOnlyCapturedTablesDdl ||
          this.connection!.isIncludedTable(schema, tableName) ||
          (ddlTable.renamedName !== null && this.connection!.isIncludedTable(
            ddlTable.renamedSchema ?? schema,
            ddlTable.renamedName,
          ));
        if (historyScopeIncludesChange && changeType !== 'TRUNCATE') {
          let historyChanges: readonly SchemaHistoryTableChange[];
          if (ddlTable.renamedName !== null) {
            const renamedSchema = ddlTable.renamedSchema ?? schema;
            historyChanges = Object.freeze([
              this.schemaHistoryTableChange('DROP', null, schema, tableName),
              ...(historyTable === undefined
                ? []
                : [this.schemaHistoryTableChange('CREATE', historyTable, renamedSchema, ddlTable.renamedName)]),
            ]);
          } else {
            historyChanges = Object.freeze([this.schemaHistoryTableChange(
              changeType,
              changeType === 'DROP' ? null : historyTable ?? null,
              schema,
              tableName,
            )]);
          }
          await this.appendSchemaHistory(position, historyChanges, change.redoSql, undefined, schema);
        }
        if (table !== undefined || ddlTable.renamedName !== null) {
          if (this.options.includeSchemaChanges) {
            schemaRecords.push(this.recordBuilder!.schemaChange(
              table ?? null,
              position,
              change.timestamp,
              undefined,
              change.redoSql,
              changeType,
              ddlTable.renamedName === null ? table?.name ?? null : `${tableName},${ddlTable.renamedName}`,
              table?.schema ?? schema,
            ));
          }
        }
        if (changeType === 'DROP') {
          tableByName.delete(tableId);
          historyTableByName.delete(tableId);
          this.tables = Object.freeze(this.tables.filter((capturedTable) =>
            `${capturedTable.schema}.${capturedTable.name}` !== tableId));
          this.historyTables = Object.freeze(this.historyTables.filter((capturedTable) =>
            `${capturedTable.schema}.${capturedTable.name}` !== tableId));
          this.recordBuilder!.invalidateTableSchema(schema, tableName);
        }
        continue;
      }
      if (change.schema === null || change.table === null || change.rowId === null) continue;
      const table = tableByName.get(`${change.schema}.${change.table}`);
      if (table === undefined) continue;
      const beforeScn = change.commitScn.subtract(Scn.ONE);
      let beforeRow = change.beforeRow !== undefined
        ? change.beforeRow === null ? null : normalizeOlrRow(table, change.beforeRow)
        : change.operation === 1 || beforeScn.isNull()
          ? null
          : await this.connection!.readRow(table, change.rowId, beforeScn, signal);
      let afterRow = change.afterRow !== undefined
        ? change.afterRow === null ? null : normalizeOlrRow(table, change.afterRow)
        : change.operation === 2
          ? null
          : await this.connection!.readRow(table, change.rowId, change.commitScn, signal);
      if (this.options.connectionAdapter === 'OLR') {
        if (beforeRow !== null && !beforeScn.isNull()) {
          beforeRow = await this.fillMissingOlrKeyValues(table, beforeRow, change.rowId, beforeScn, signal);
        }
        if (afterRow !== null && change.operation !== 2) {
          afterRow = await this.fillMissingOlrKeyValues(table, afterRow, change.rowId, change.commitScn, signal);
        }
      }
      if (change.operation !== 2 && afterRow === null) continue;
      if (change.operation !== 1 && beforeRow === null) continue;
      const position: OracleRecordPositionData = Object.freeze({
        eventScn: change.scn,
        startScn: change.startScn,
        commitScn: change.commitScn,
        ...(this.options.connectionAdapter === 'OLR' ? {
          adapter: 'OLR' as const,
          offsetScn: change.commitScn,
          ...(change.scnIndex === undefined ? {} : { scnIndex: change.scnIndex }),
        } : {}),
        snapshotScn: this.snapshotScn,
        transactionId: change.transactionId,
        sequence: change.sequence,
        rowId: change.rowId,
        redoSql: change.redoSql,
        username: change.username,
        startTimestamp: change.startTimestamp,
        commitTimestamp: change.commitTimestamp,
        pendingTransactions: this.pendingTransactions,
      });
      const operation = change.operation === 1 ? 'c' : change.operation === 2 ? 'd' : 'u';
      events.push({
        table,
        operation,
        beforeRow,
        afterRow,
        rowId: change.rowId,
        position,
        timestamp: change.timestamp,
        signal: this.isSignalTable(table)
          ? signalFromOracleChange(change.operation, beforeRow, afterRow, this.options.incrementalSnapshotWatermarkingStrategy)
          : null,
      });
    }
    const initialRecords = schemaRecords.map((record) => this.storeIncrementalOffset(record));
    if (initialRecords.length > 0) await this.pushBatch(initialRecords, signal);
    if (events.length === 0) return;

    const perCollectionCounts = new Map<string, number>();
    for (const event of events) {
      const topic = this.options.topicNamingStrategy.dataChangeTopic(dataCollectionId({
        identifier: `${event.table.schema}.${event.table.name}`,
        schema: event.table.schema,
        table: event.table.name,
      }));
      perCollectionCounts.set(topic, (perCollectionCounts.get(topic) ?? 0) + 1);
    }
    let output: SourceRecord[] = [];
    const collectionOrder = new Map<string, number>();
    let firstRecord: SourceRecord | null = null;
    let lastRecord: SourceRecord | null = null;
    const flush = async (): Promise<void> => {
      if (output.length === 0) return;
      await this.pushBatch(output, signal);
      output = [];
    };
    let beginSent = false;
    for (const [index, event] of events.entries()) {
      const baseOffset = oracleOffsetFor(event.position);
      const offsetBeforeSignal = this.incrementalContext.snapshotRunning
        ? this.incrementalContext.store(baseOffset) as SourceOffset
        : baseOffset;
      if (event.signal !== null) {
        if (this.options.provideTransactionMetadata && firstRecord === null) {
          const firstCandidate = this.recordBuilder!.build(
            event.table, event.operation, event.beforeRow, event.afterRow, event.position,
            event.timestamp, undefined, offsetBeforeSignal,
          );
          output.push(this.recordBuilder!.transactionBoundary(
            'BEGIN', group.transactionId, events.length, perCollectionCounts,
            firstCandidate.timestamp ?? Date.now(), firstCandidate.sourceOffset,
          ));
          beginSent = true;
          await flush();
        } else {
          await flush();
        }
        const command = parseStandardSignalCommand(event.signal) ?? undefined;
        await this.serializeSignalOperation(() => this.processSignal(event.signal!, command, offsetBeforeSignal));
      }

      this.deduplicateIncrementalWindow(event.table, event.beforeRow, event.afterRow, event.rowId);
      const isWindowClose = event.signal?.type === 'snapshot-window-close';
      const sourceOffset = isWindowClose
        ? offsetBeforeSignal
        : this.incrementalContext.snapshotRunning
          ? this.incrementalContext.store(baseOffset) as SourceOffset
          : baseOffset;
      const record = this.recordBuilder!.build(
        event.table,
        event.operation,
        event.beforeRow,
        event.afterRow,
        event.position,
        event.timestamp,
        undefined,
        sourceOffset,
      );
      const topic = record.topic ?? '';
      const order = (collectionOrder.get(topic) ?? 0) + 1;
      collectionOrder.set(topic, order);
      const eventContext: TransactionContext = Object.freeze({
        transactionId: group.transactionId,
        totalEventCount: index + 1,
        perDataCollectionEventCount: perCollectionCounts,
      });
      if (this.options.provideTransactionMetadata) {
        this.recordBuilder!.addTransactionBlock(record, eventContext, order);
        if (firstRecord === null) {
          firstRecord = record;
          if (!beginSent) {
            output.push(this.recordBuilder!.transactionBoundary(
              'BEGIN', group.transactionId, events.length, perCollectionCounts,
              record.timestamp ?? Date.now(), record.sourceOffset,
            ));
            beginSent = true;
          }
        }
        lastRecord = record;
      }
      output.push(record);
      if (event.operation === 'd' && this.options.tombstonesOnDelete) output.push(this.recordBuilder!.tombstone(record));
      if (output.length >= this.options.incrementalSnapshotChunkSize) await flush();
    }
    if (this.options.provideTransactionMetadata && firstRecord !== null && lastRecord !== null) {
      output.push(this.recordBuilder!.transactionBoundary(
        'END', group.transactionId, events.length, perCollectionCounts,
        firstRecord.timestamp ?? Date.now(), lastRecord.sourceOffset,
      ));
    }
    await flush();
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
        const serialized = serializeOracleKey([rowId]);
        this.incrementalChangedKeys.add(serialized);
        this.incrementalWindow.delete(serialized);
      }
      return;
    }
    for (const row of [before, after]) {
      if (row === null) continue;
      const key = this.incrementalWindowKeyColumns.map((column) => lookupRowValue(row, column));
      if (key.some((value) => value === undefined || value === null)) continue;
      const serialized = serializeOracleKey(key);
      this.incrementalChangedKeys.add(serialized);
      this.incrementalWindow.delete(serialized);
    }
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
      let compiled: RegExp;
      try {
        compiled = new RegExp(`^(?:${condition.dataCollectionPattern})$`, 'i');
      } catch (error) {
        throw new ConnectDataError(
          `Invalid incremental snapshot data-collection pattern '${condition.dataCollectionPattern}'`,
          { cause: error },
        );
      }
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
    const connection = new OracleConnection(this.options);
    this.incrementalSnapshotConnection = connection;
    try {
      await connection.connect();
      const availableTables = await connection.readTables(signal);
      const tableById = new Map(availableTables.map((table) => [
        oracleTableIdentifier(this.databaseName, table).toLowerCase(), table,
      ]));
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
          throw new ConnectDataError(`Incremental snapshot table '${current.identifier}' is not available in Oracle`);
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
          const serialized = serializeOracleKey(key);
          if (!this.incrementalChangedKeys.has(serialized)) this.incrementalWindow.set(serialized, row);
        }
        const lastRow = rows.at(-1);
        const lastKey = lastRow === undefined ? null : keyColumns.map((column) => lookupRowValue(lastRow, column));
        if (lastKey !== null) this.incrementalContext.nextChunkPosition(lastKey);
        else this.incrementalContext.nextChunkPosition(null);
        await this.emitSnapshotWatermark(`${chunkId}-close`, 'snapshot-window-close', current, connection, signal);
        if (signal.aborted || this.finished) return;
        if (rows.length < this.options.incrementalSnapshotChunkSize ||
          lastKey !== null && serializeOracleKey(lastKey) === serializeOracleKey(maximumKey)) {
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
    try {
      const table = this.incrementalWindowTable;
      const position = oraclePositionForOffset(sourceOffset, this.snapshotScn, this.pendingTransactions);
      if (table !== null && position !== null) {
        let batch: SourceRecord[] = [];
        const baseOffset = sourceOffset ?? oracleOffsetFor(position);
        for (const snapshotRow of this.incrementalWindow.values()) {
          const key = this.incrementalWindowKeyColumns.map((column) => lookupRowValue(snapshotRow, column));
          this.incrementalContext.sendEvent(key);
          const markedOffset: SourceOffset = Object.freeze({
            ...baseOffset,
            snapshot: 'incremental',
            snapshot_completed: false,
          });
          const snapshotOffset = this.incrementalContext.snapshotRunning
            ? this.incrementalContext.store(markedOffset) as SourceOffset
            : markedOffset;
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
          }
        }
        if (batch.length > 0) await this.pushBatch(batch, this.signal!);
      }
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

  private completeCurrentSnapshotCollection(): void {
    this.incrementalContext.nextDataCollection();
    if (!this.incrementalContext.snapshotRunning) this.incrementalContext.unsetCorrelationId();
  }

  private applySnapshotStopRequests(): void {
    for (const pattern of this.incrementalContext.getDataCollectionsToStop()) {
      let compiled: RegExp;
      try {
        compiled = new RegExp(`^(?:${pattern})$`, 'i');
      } catch (error) {
        throw new ConnectDataError(`Invalid incremental snapshot stop pattern '${pattern}'`, { cause: error });
      }
      for (const collection of this.incrementalContext.getDataCollections()) {
        const shortIdentifier = collection.identifier.split('.').slice(-2).join('.');
        if (compiled.test(collection.identifier) || compiled.test(shortIdentifier)) {
          this.incrementalContext.removeDataCollectionFromSnapshot(collection.identifier);
        }
      }
    }
  }

  private storeIncrementalOffset(record: SourceRecord): SourceRecord {
    if (!this.incrementalContext.snapshotRunning) return record;
    return withSourceOffset(record, this.incrementalContext.store(record.sourceOffset) as SourceOffset);
  }

  private shouldSnapshot(offset: SourceOffset | null, savedPositionAvailable: boolean | null): boolean {
    if (this.options.snapshotMode === 'when_needed') {
      return this.options.snapshotter.shouldSnapshotData(
        offset !== null,
        offset?.snapshot !== undefined && offset.snapshot_completed !== true,
      ) ||
        savedPositionAvailable === false;
    }
    return this.options.snapshotter.shouldSnapshotData(
      offset !== null,
      offset?.snapshot !== undefined && offset.snapshot_completed !== true,
    );
  }

  private async isSavedPositionAvailable(position: Scn, signal: AbortSignal): Promise<boolean> {
    const currentScn = await this.connection!.readCurrentScn(signal);
    let requiredScn = position;
    for (const startScn of this.pendingTransactions.values()) {
      if (startScn.compareTo(currentScn) > 0) continue;
      const transactionStart = startScn.subtract(Scn.ONE);
      if (transactionStart.compareTo(requiredScn) < 0) requiredScn = transactionStart;
    }
    const oldestAvailableScn = await this.connection!.readFirstAvailableScn(signal);
    return !oldestAvailableScn.isAvailable() || !requiredScn.isAvailable() ||
      oldestAvailableScn.compareTo(requiredScn.add(Scn.ONE)) <= 0;
  }

  private async pushBatch(records: readonly SourceRecord[], signal: AbortSignal): Promise<void> {
    const pushed = await this.queue.push(records, signal);
    if (!pushed && !signal.aborted) throw new ConnectDataError('Oracle source record queue closed before delivery');
  }

  private replacePendingTransactions(transactions: ReadonlyMap<string, Scn>): void {
    this.pendingTransactions.clear();
    for (const [transactionId, startScn] of transactions) this.pendingTransactions.set(transactionId, startScn);
  }

  private async fillMissingOlrKeyValues(
    table: OracleCapturedTable,
    row: Readonly<Record<string, unknown>>,
    rowId: string,
    scn: Scn,
    signal: AbortSignal,
  ): Promise<Readonly<Record<string, unknown>>> {
    const missingKeys = table.primaryKey.filter((column) => lookupRowValue(row, column) === null ||
      lookupRowValue(row, column) === undefined);
    if (missingKeys.length === 0) return row;
    const fallback = await this.connection!.readRow(table, rowId, scn, signal);
    if (fallback === null) return row;
    const resolved: Record<string, unknown> = { ...row };
    for (const column of missingKeys) {
      const value = lookupRowValue(fallback, column);
      if (value !== undefined) resolved[column] = value;
    }
    return Object.freeze(resolved);
  }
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
  readonly timestamp: Date | string | null;
  readonly signal: DebeziumSignal | null;
}

interface PendingRecordBatch {
  readonly records: readonly SourceRecord[];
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
    this.pending.push({ records: Object.freeze([...records]), processed: new Set(), resolve, reject, settled: false });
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
    if (batch === null || !batch.records.includes(record)) {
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

function snapshotPosition(scn: Scn, pendingTransactions: ReadonlyMap<string, Scn>): OracleRecordPositionData {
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
    pendingTransactions,
  });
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

function serializeOracleKey(values: readonly unknown[]): string {
  return JSON.stringify(values.map(oracleKeyIdentity));
}

function oracleKeyIdentity(value: unknown): unknown {
  if (typeof value === 'bigint') return { $type: 'number', value: normalizeOracleNumber(value.toString()) };
  if (value instanceof Date) return { $type: 'date', value: value.getTime() };
  if (value instanceof Uint8Array) return { $type: 'bytes', value: Buffer.from(value).toString('base64') };
  if (typeof value === 'number') return { $type: 'number', value: normalizeOracleNumber(String(value)) };
  if (typeof value === 'string' && /^[-+]?\d+(?:\.\d+)?(?:[eE][-+]?\d+)?$/.test(value.trim())) {
    return { $type: 'number', value: normalizeOracleNumber(value) };
  }
  if (typeof value === 'string' && /^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}/.test(value)) {
    const timestamp = Date.parse(/[zZ]|[+-]\d{2}:?\d{2}$/.test(value) ? value : `${value.replace(' ', 'T')}Z`);
    if (Number.isSafeInteger(timestamp)) return { $type: 'date', value: timestamp };
  }
  if (Array.isArray(value)) return value.map(oracleKeyIdentity);
  return value;
}

function normalizeOracleNumber(value: string): string {
  const match = /^([-+]?)(\d+)(?:\.(\d*))?(?:[eE]([-+]?\d+))?$/.exec(value.trim());
  if (match === null) return value;
  const sign = match[1] === '-' ? '-' : '';
  const integer = match[2]!.replace(/^0+(?=\d)/, '');
  const fraction = (match[3] ?? '').replace(/0+$/, '');
  const exponent = Number(match[4] ?? '0');
  if (!Number.isSafeInteger(exponent) || Math.abs(exponent) > 10_000) return value;
  const digits = `${integer}${fraction}`;
  const decimalPosition = integer.length + exponent;
  let normalized: string;
  if (decimalPosition <= 0) normalized = `0.${'0'.repeat(-decimalPosition)}${digits}`;
  else if (decimalPosition >= digits.length) normalized = `${digits}${'0'.repeat(decimalPosition - digits.length)}`;
  else normalized = `${digits.slice(0, decimalPosition)}.${digits.slice(decimalPosition)}`;
  const [whole = '0', decimal = ''] = normalized.split('.');
  const trimmedWhole = whole.replace(/^0+(?=\d)/, '');
  const trimmedDecimal = decimal.replace(/0+$/, '');
  return `${sign}${trimmedWhole}${trimmedDecimal.length === 0 ? '' : `.${trimmedDecimal}`}`;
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
): Readonly<Record<string, unknown>> {
  const row: Record<string, unknown> = {};
  for (const column of table.columns) {
    const value = lookupRowValue(values, column.name);
    row[column.name] = value === undefined ? null : normalizeOlrColumnValue(column, value);
  }
  return Object.freeze(row);
}

function normalizeOlrColumnValue(column: OracleCapturedTable['columns'][number], value: unknown): unknown {
  if (typeof value === 'string' && ['RAW', 'LONG RAW', 'BLOB', 'BFILE'].includes(column.typeName.toUpperCase())) {
    if (!/^(?:[0-9a-f]{2})*$/i.test(value)) {
      throw new ConnectDataError(`Oracle OLR binary value for ${column.name} is not an even-length hexadecimal string`);
    }
    return Buffer.from(value, 'hex');
  }
  const typeName = column.typeName.toUpperCase();
  if (['DATE', 'TIMESTAMP', 'TIMESTAMP WITH TIME ZONE', 'TIMESTAMP WITH LOCAL TIME ZONE'].includes(typeName)) {
    if (typeName === 'TIMESTAMP WITH TIME ZONE' && typeof value === 'string' && value.includes(',')) {
      const [epochPart, zonePart] = value.split(',', 2);
      if (epochPart !== undefined && zonePart !== undefined && /^[-+]?\d+$/.test(epochPart)) {
        return olrTimestampWithZone(BigInt(epochPart), zonePart);
      }
    }
    const epoch = exactInteger(value);
    if (epoch !== null) {
      if (typeName === 'TIMESTAMP WITH TIME ZONE' || typeName === 'TIMESTAMP WITH LOCAL TIME ZONE') {
        return new Date(Number(epoch / 1_000_000n)).toISOString();
      }
      return epoch / 1_000_000n;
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
  const milliseconds = epochNanos / 1_000_000n;
  const date = new Date(Number(milliseconds));
  if (!Number.isFinite(date.getTime())) throw new ConnectDataError('Oracle OLR timestamp is outside the supported date range');
  const fixedOffset = /^([+-])(\d{2}):(\d{2})$/.exec(zone);
  if (fixedOffset !== null) {
    const minutes = (Number(fixedOffset[2]) * 60 + Number(fixedOffset[3])) * (fixedOffset[1] === '-' ? -1 : 1);
    const local = new Date(date.getTime() + minutes * 60_000).toISOString().slice(0, 23);
    return `${local}${fixedOffset[1]}${fixedOffset[2]}:${fixedOffset[3]}`;
  }
  try {
    const parts = new Intl.DateTimeFormat('en-CA', {
      timeZone: zone,
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
      fractionalSecondDigits: 3,
      hourCycle: 'h23',
    }).formatToParts(date);
    const part = (type: Intl.DateTimeFormatPartTypes): string =>
      parts.find((candidate) => candidate.type === type)?.value ?? '';
    const year = part('year');
    const month = part('month');
    const day = part('day');
    const hour = part('hour');
    const minute = part('minute');
    const second = part('second');
    const fraction = part('fractionalSecond').padEnd(3, '0');
    const local = `${year}-${month}-${day}T${hour}:${minute}:${second}.${fraction}`;
    const localAsUtc = Date.UTC(Number(year), Number(month) - 1, Number(day), Number(hour), Number(minute), Number(second), date.getUTCMilliseconds());
    const offsetMinutes = Math.round((localAsUtc - date.getTime()) / 60_000);
    const sign = offsetMinutes < 0 ? '-' : '+';
    const absoluteOffset = Math.abs(offsetMinutes);
    return `${local}${sign}${String(Math.floor(absoluteOffset / 60)).padStart(2, '0')}:${String(absoluteOffset % 60).padStart(2, '0')}`;
  } catch {
    return date.toISOString();
  }
}

function oraclePositionForOffset(
  offset: SourceOffset | null,
  fallbackSnapshotScn: Scn | null,
  pendingTransactions: ReadonlyMap<string, Scn>,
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
    pendingTransactions,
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
