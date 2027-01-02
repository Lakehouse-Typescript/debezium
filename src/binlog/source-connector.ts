/// <reference lib="esnext.disposable" preserve="true" />
import type { AnyBinlogEvent, BinlogEventByTypeName, ColumnSchema } from '@vlasky/zongji';
import type {
  ConnectorConfig,
  ConnectorContext,
  SourceConnector,
  SourceOffset,
  SourceTask,
  SourceTaskContext,
} from '../connect/connector.js';
import { ConnectDataError, Struct } from '../connect/data.js';
import type { SourceRecord } from '../connect/record.js';
import type { SchemaChangeTable } from '../connect/schema-change.js';
import type { SchemaHistoryTableChange } from '../connect/schema-history.js';
import { parseStandardSignalCommand, rejectUnreadableSignal, warnIgnoredSignal, type DebeziumSignal, type StandardSignalCommand } from '../connect/signals.js';
import type { TransactionContext } from '../connect/transaction.js';
import { DEBEZIUM_VERSION } from '../core/version.js';
import { ColumnMappers } from '../relational/column-mappers.js';
import { CustomConverterRegistry } from '../relational/custom-converters.js';
import {
  BinlogClient,
  columnTypeCodes,
  opensTransaction,
  statementKind,
  type BinlogStartOptions,
  type TableMapEvent,
} from './client.js';
import { BinlogTableCatalog, type BinlogDdlChange, type BinlogTableName } from './ddl.js';
import { restoreSchemaHistory, serializeSchemaHistoryTableChange } from './history.js';
import { BinlogIncrementalSnapshots } from './incremental-snapshot.js';
import {
  isIncludedDatabase,
  isIncludedTable,
  isSignalTable,
  isStoredSchemaHistoryTable,
  normalizeOptions,
  type BinlogConnectorFlavor,
  type BinlogSourceConnectorOptions,
  type MariaDbSourceConnectorOptions,
  type MySqlSourceConnectorOptions,
  type NormalizedBinlogOptions,
} from './options.js';
import { RecordBatchQueue } from './record-queue.js';
import {
  BinlogRecordFactory,
  type BinlogEventPosition,
  type BinlogRow,
  type BinlogTableContext,
} from './records.js';
import {
  inspectServer,
  isRetryableServerError,
  negotiateTls,
  openBinlogConnection,
  readTables,
  type BinlogConnection,
  type BinlogServerState,
} from './server.js';
import { BinlogInitialSnapshot } from './snapshot.js';
import { binlogColumn, matchesBinlogType } from './table-schema.js';

export type {
  BinlogConnectorFlavor,
  BinlogSkippedOperation,
  BinlogSnapshotLockingMode,
  BinlogSourceConnectorOptions,
  MariaDbSourceConnectorOptions,
  MySqlSourceConnectorOptions,
} from './options.js';

/** Records handed to the worker by one poll. */
const POLL_RECORDS = 2_048;
/** Row changes and bytes after which a transaction is delivered in parts instead of being held in memory. */
const TRANSACTION_CHUNK_ROWS = 2_048;
const TRANSACTION_CHUNK_BYTES = 16 * 1024 * 1024;
const QUEUE_BYTES = 64 * 1024 * 1024;
/** Received events and bytes that may wait for processing before the server is asked to pause. */
const MAX_PENDING_EVENTS = 10_000;
const MAX_PENDING_BYTES = 32 * 1024 * 1024;

export class BinlogSourceConnector implements SourceConnector {
  private readonly options: NormalizedBinlogOptions;
  private customConverters: CustomConverterRegistry;
  private columnMappers: ColumnMappers;
  private task: BinlogSourceTask | null = null;
  private started = false;

  constructor(flavor: BinlogConnectorFlavor, options: BinlogSourceConnectorOptions) {
    this.options = normalizeOptions(flavor, options);
    this.customConverters = new CustomConverterRegistry(this.options.customConverters);
    this.columnMappers = this.options.columnMappers ?? new ColumnMappers();
  }

  version(): string {
    return DEBEZIUM_VERSION;
  }

  taskFactory(): { create(): SourceTask } {
    return {
      create: () => {
        if (this.task !== null) throw new ConnectDataError('Binlog source connector creates one task');
        this.task = new BinlogSourceTask(this.options, this.customConverters, this.columnMappers);
        return this.task;
      },
    };
  }

  async start(config: ConnectorConfig, _context: ConnectorContext): Promise<void> {
    if (this.started) throw new ConnectDataError('Binlog source connector can only start once');
    this.started = true;
    const configured = await this.options.customConverterFactoryRegistry.createFromConfig(config);
    this.customConverters = new CustomConverterRegistry([
      ...this.options.customConverters,
      ...configured.instances(),
    ]);
    this.columnMappers = this.options.columnMappers ?? ColumnMappers.create(config);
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

  [Symbol.asyncDispose](): Promise<void> {
    return this.stop();
  }
}

export class MySqlSourceConnector extends BinlogSourceConnector {
  constructor(options: MySqlSourceConnectorOptions) {
    super('mysql', options);
  }
}

export class MariaDbSourceConnector extends BinlogSourceConnector {
  constructor(options: MariaDbSourceConnectorOptions) {
    super('mariadb', options);
  }
}

type RowOperation = 'c' | 'u' | 'd';

interface PendingRow {
  readonly context: BinlogTableContext;
  readonly operation: RowOperation;
  readonly before: BinlogRow | null;
  readonly after: BinlogRow | null;
  readonly position: BinlogEventPosition;
  readonly index: number;
}

/** A transaction being read. Its rows are turned into records once the offset to store with them is known. */
interface Transaction {
  readonly gtid: string | null;
  readonly position: number;
  readonly timestamp: number;
  thread: number | null;
  /** Set by its BEGIN or first row; a GTID alone may also belong to a schema change. */
  started: boolean;
  announced: boolean;
  rows: PendingRow[];
  bytes: number;
  changes: number;
  records: number;
  readonly recordsByTable: Map<string, number>;
  readonly signals: DebeziumSignal[];
}

interface StreamedTable {
  readonly context: BinlogTableContext;
  readonly captured: boolean;
  readonly signal: boolean;
}

type PendingEvent =
  | { readonly event: AnyBinlogEvent; readonly gtids: string | undefined }
  | 'heartbeat';

class BinlogSourceTask implements SourceTask {
  private readonly queue: RecordBatchQueue;
  private readonly shutdown = new AbortController();
  private signal: AbortSignal = this.shutdown.signal;
  private context: SourceTaskContext | null = null;
  private server!: BinlogServerState;
  private factory!: BinlogRecordFactory;
  private catalog!: BinlogTableCatalog;
  private incremental!: BinlogIncrementalSnapshots;
  private snapshot: BinlogInitialSnapshot | null = null;
  private client: BinlogClient | null = null;
  /** Runs the snapshot, the start of streaming, and reconnects. */
  private background: Promise<void> = Promise.resolve();
  private reconnecting = false;
  private readonly pending: PendingEvent[] = [];
  private pendingBytes = 0;
  private processing: Promise<void> | null = null;
  private filename = '';
  private position = 0;
  /** The offset after the last change handed to the queue; streaming resumes here. */
  private offset: SourceOffset = Object.freeze({});
  private transaction: Transaction | null = null;
  private readonly tables = new Map<number, StreamedTable>();
  private signalOperations: Promise<void> = Promise.resolve();
  private heartbeat: NodeJS.Timeout | null = null;
  private heartbeatConnection: BinlogConnection | null = null;
  private readonly warnings = new Set<string>();
  private finished = false;
  private started = false;

  constructor(
    private options: NormalizedBinlogOptions,
    private readonly customConverters: CustomConverterRegistry,
    private readonly columnMappers: ColumnMappers,
  ) {
    this.queue = new RecordBatchQueue({
      batches: options.maxBufferedTransactions,
      records: options.maxQueueSize,
      bytes: QUEUE_BYTES,
    });
  }

  async start(_config: ConnectorConfig, context: SourceTaskContext): Promise<void> {
    if (this.started) throw new ConnectDataError('Binlog source task can only start once');
    this.started = true;
    this.context = context;
    this.signal = AbortSignal.any([context.signal, this.shutdown.signal]);
    if (this.signal.aborted) return this.finish();
    this.signal.addEventListener('abort', () => this.release(), { once: true });

    try {
      await this.open(context);
    } catch (error) {
      const stopped = this.signal.aborted;
      this.shutdown.abort(error);
      await this.options.schemaHistoryStore.close?.().catch(() => undefined);
      if (stopped) return;
      throw error;
    }
  }

  private async open(context: SourceTaskContext): Promise<void> {
    const options = this.options = await negotiateTls(this.options);
    const previous = await context.offsets.getOffset({ server: options.topicPrefix });
    const history = await options.schemaHistoryStore.load();
    this.server = await inspectServer(options, previous);
    this.factory = new BinlogRecordFactory(options, this.customConverters, this.columnMappers, this.server.serverId);
    this.catalog = new BinlogTableCatalog({
      includeComments: options.includeSchemaComments,
      lowerCaseNames: this.server.lowerCaseNames,
      explicitTimestampDefaults: this.server.explicitTimestampDefaults,
      serverCharset: this.server.charset,
    });
    for (const [database, charset] of this.server.databaseCharsets) this.catalog.setDatabaseCharset(database, charset);
    if (previous !== null) restoreSchemaHistory(this.catalog, history, options.topicPrefix, previous);
    this.incremental = new BinlogIncrementalSnapshots({
      options,
      factory: this.factory,
      signal: this.signal,
      offset: () => this.offset,
      emit: (records, bytes) => this.emit(records, bytes),
      fail: (error) => this.fail(error),
      withConnection: (operation) => this.withConnection(operation),
    }, previous);

    const interrupted = previous !== null && isIncompleteSnapshotOffset(previous);
    if (options.snapshotMode === 'recovery' && interrupted) {
      throw new ConnectDataError('MySQL and MariaDB recovery mode requires a completed snapshot checkpoint');
    }
    const positionLost = previous !== null && this.server.savedPositionAvailable === false;
    const data = options.snapshotter.shouldSnapshotData(previous !== null, interrupted) ||
      (options.snapshotMode === 'when_needed' && positionLost);
    const schema = options.snapshotter.shouldSnapshotSchema(previous !== null, interrupted);
    const resumes = previous !== null && !data && !interrupted;
    const streams = options.snapshotter.shouldStream();
    if (resumes && positionLost && streams) {
      throw new ConnectDataError(
        'The server no longer has the binlog at the saved position; set snapshot.mode=when_needed to take a new snapshot',
      );
    }
    const resumeOptions = resumes
      ? offsetStartOptions(previous, !this.server.resumesFromGtids || (options.snapshotMode === 'recovery' && options.ignoreGtidOnRecovery))
      : null;
    if (!data && !schema) {
      if (!streams) return this.finish();
      if (history.length === 0 && previous !== null) {
        this.warnOnce(
          'DEBEZIUM_NO_SCHEMA_HISTORY',
          'No schema history was found for the saved binlog position. Rows written before a table was altered can only ' +
          'be read with it, or with binlog_row_metadata=FULL; configure a persistent schema history store',
        );
      }
      if (resumes) this.offset = streamingOffset(previous);
      await this.stream(resumeOptions ?? { startAtEnd: true });
      return;
    }

    const snapshot = new BinlogInitialSnapshot(options, this.signal);
    this.snapshot = snapshot;
    const { coordinates, tables } = await snapshot.begin();
    // In recovery mode the current definitions stand in for a lost history, while streaming resumes where it stopped.
    this.catalog.clear();
    for (const { table } of tables) this.catalog.set(table);
    const snapshotOffset: SourceOffset = Object.freeze({
      file: coordinates.filename,
      pos: coordinates.position,
      ...(coordinates.gtids === null ? {} : { gtids: coordinates.gtids }),
    });
    this.offset = resumes ? streamingOffset(previous) : snapshotOffset;
    await options.schemaHistoryStore.append(Object.freeze({
      source: this.schemaHistorySource(),
      position: Object.freeze({ ...this.offset, row: 0, snapshot: 'true' }),
      tableChanges: Object.freeze(tables
        .filter(({ table }) => isStoredSchemaHistoryTable(options, table.database!, table.name!))
        .map(({ table }) => serializeSchemaHistoryTableChange('CREATE', table.database!, table.name!, table))),
      ts_ms: Date.now(),
    }));
    this.inBackground(async () => {
      await snapshot.emit(coordinates, tables, { data, schema }, this.factory, (records, bytes) => this.emit(records, bytes));
      this.snapshot = null;
      options.snapshotter.snapshotCompleted?.();
      if (streams) await this.stream(resumeOptions ?? offsetStartOptions(snapshotOffset, false));
      else this.finish();
    });
  }

  async poll(): Promise<readonly SourceRecord[] | null> {
    if (!this.started) throw new ConnectDataError('Binlog source task has not started');
    return this.queue.take(this.signal, POLL_RECORDS);
  }

  isFinished(): boolean {
    return this.finished;
  }

  handleSignal(signal: DebeziumSignal, command?: StandardSignalCommand): Promise<void> {
    return this.serializeSignalOperation(() => this.processSignal(signal, command));
  }

  async stop(): Promise<void> {
    this.shutdown.abort(new Error('Binlog source task stopped'));
    this.release();
    await this.background;
    await this.processed();
    if (this.started && this.incremental !== undefined) await this.incremental.close();
    await this.options.schemaHistoryStore.close?.();
  }

  /** Closes every connection, which ends whatever is still being read. */
  private release(): void {
    this.finish();
    if (this.heartbeat !== null) clearInterval(this.heartbeat);
    this.heartbeat = null;
    this.client?.stop();
    this.client = null;
    void this.snapshot?.close();
    this.heartbeatConnection?.destroy();
    this.heartbeatConnection = null;
    this.pending.length = 0;
  }

  private inBackground(operation: () => Promise<void>): void {
    this.background = this.background.then(operation).catch((error: unknown) => {
      if (!this.signal.aborted) this.fail(asError(error));
    });
  }

  private async emit(records: readonly SourceRecord[], bytes: number): Promise<void> {
    if (!await this.queue.push(records, this.signal, bytes)) {
      this.signal.throwIfAborted();
      throw new ConnectDataError('The record queue closed before all records were delivered');
    }
  }

  private async stream(startOptions: BinlogStartOptions): Promise<void> {
    await this.connect(startOptions);
    if (this.options.heartbeatIntervalMs > 0) {
      this.heartbeat = setInterval(() => {
        if (this.reconnecting || this.pending.includes('heartbeat')) return;
        this.pending.push('heartbeat');
        this.process();
      }, this.options.heartbeatIntervalMs);
    }
    this.incremental.startStreaming();
  }

  private async connect(startOptions: BinlogStartOptions): Promise<void> {
    const client: BinlogClient = new BinlogClient(this.options.connection, {
      captures: (database, table) => isIncludedTable(this.options, database, table) || isSignalTable(this.options, database, table),
      columns: async (event) => {
        // Statements received before this event may still have to change the definition.
        await this.processed();
        return columnSchemas(await this.tableDefinition(event));
      },
      event: (event, gtids) => {
        if (this.client !== client) return;
        this.pending.push({ event, gtids });
        this.pendingBytes += event.size;
        if (this.pending.length >= MAX_PENDING_EVENTS || this.pendingBytes >= MAX_PENDING_BYTES) client.pause();
        this.process();
      },
      failed: (error) => {
        if (this.client !== client || this.signal.aborted) return;
        if (isRetryableServerError(error)) this.reconnect(error);
        else this.fail(error);
      },
    });
    this.client = client;
    this.tables.clear();
    this.filename = startOptions.filename ?? '';
    this.position = startOptions.position ?? 0;
    await client.start(this.options.serverId, startOptions, this.signal);
    if (startOptions.startAtEnd) {
      const { filename, position, gtids } = client;
      if (filename === null || position === null) {
        throw new ConnectDataError('Could not read the current binlog filename and position');
      }
      this.filename = filename;
      this.position = position;
      this.offset = Object.freeze({
        file: filename,
        pos: position,
        ...(this.server.resumesFromGtids && gtids !== undefined ? { gtids } : {}),
      });
    }
  }

  private reconnect(initialError: Error): void {
    if (this.reconnecting) return;
    this.reconnecting = true;
    this.client?.stop();
    this.client = null;
    this.inBackground(async () => {
      await this.processed();
      this.transaction = null;
      const { reconnect } = this.options;
      let error = initialError;
      for (let attempt = 0; !this.signal.aborted; attempt++) {
        if (attempt >= reconnect.maxRetries) {
          throw new ConnectDataError(`Binlog reconnect failed after ${attempt} attempts`, { cause: error });
        }
        await delay(Math.min(reconnect.initialDelayMs * 2 ** Math.min(attempt, 30), reconnect.maxDelayMs), this.signal);
        if (this.signal.aborted) return;
        try {
          this.reconnecting = false;
          await this.connect(offsetStartOptions(this.offset, !this.server.resumesFromGtids));
          return;
        } catch (failure) {
          this.reconnecting = true;
          if (this.signal.aborted) return;
          error = asError(failure);
          if (!isRetryableServerError(error)) throw error;
        }
      }
    });
  }

  /** Works through the received events in order, one at a time. */
  private process(): void {
    this.processing ??= this.processPending().catch((error: unknown) => {
      if (!this.signal.aborted) this.fail(asError(error));
    }).finally(() => {
      this.processing = null;
      if (this.pending.length > 0 && !this.signal.aborted) this.process();
    });
  }

  /** Resolves once every event received so far has been dealt with. */
  private async processed(): Promise<void> {
    while (this.processing !== null) await this.processing;
  }

  private async processPending(): Promise<void> {
    while (this.pending.length > 0) {
      const batch = this.pending.splice(0);
      for (const entry of batch) {
        this.signal.throwIfAborted();
        // Awaiting only when there is something to wait for keeps long runs of rows fast.
        const waiting = entry === 'heartbeat' ? this.sendHeartbeat() : this.handleEvent(entry.event, entry.gtids);
        if (waiting !== undefined) await waiting;
        if (entry !== 'heartbeat') this.pendingBytes -= entry.event.size;
      }
      if (this.pendingBytes < MAX_PENDING_BYTES / 2) this.client?.resume();
    }
  }

  private handleEvent(event: AnyBinlogEvent, gtids: string | undefined): Promise<void> | undefined {
    const type = event.getTypeName();
    if (type === 'Rotate') {
      const { binlogName, position } = event as BinlogEventByTypeName<'Rotate'>;
      this.filename = binlogName;
      this.position = position;
      return undefined;
    }
    // MariaDB leaves out the position of events inside a transaction; the last known one stands in for it.
    const start = event.nextPosition > event.size ? event.nextPosition - event.size : this.position;
    if (event.nextPosition > 0 && type !== 'Format' && type !== 'Heartbeat') this.position = event.nextPosition;
    switch (type) {
      case 'Gtid':
      case 'AnonymousGtid':
      case 'MariadbGtid':
        this.transaction = newTransaction(event.gtid ?? null, start, event.timestamp);
        return undefined;
      case 'Query':
        return this.handleQuery(event as BinlogEventByTypeName<'Query'>, start, gtids);
      case 'TableMap':
        return this.handleTableMap(event as TableMapEvent);
      case 'WriteRows':
        return this.handleRows(event as BinlogEventByTypeName<'WriteRows'>, 'c', start);
      case 'UpdateRows':
        return this.handleRows(event as BinlogEventByTypeName<'UpdateRows'>, 'u', start);
      case 'DeleteRows':
        return this.handleRows(event as BinlogEventByTypeName<'DeleteRows'>, 'd', start);
      case 'Xid':
      case 'XaPrepare':
        return this.completeTransaction(event, gtids);
      case 'TransactionPayload':
        throw new ConnectDataError(
          'The server compresses binlog transactions, which this connector cannot read; set binlog_transaction_compression=OFF',
        );
      case 'PartialUpdateRows':
        throw new ConnectDataError(
          'The server logs partial JSON updates, which this connector cannot read; set binlog_row_value_options to an empty value',
        );
      case 'Unknown':
        throw new ConnectDataError('The binlog contains an event type this connector cannot read');
      default:
        return undefined;
    }
  }

  private handleQuery(
    event: BinlogEventByTypeName<'Query'>,
    start: number,
    gtids: string | undefined,
  ): Promise<void> | undefined {
    const sql = event.query.trim().replace(/;+\s*$/, '');
    switch (statementKind(sql)) {
      case 'begin': {
        const transaction = this.transaction ??= newTransaction(event.gtid ?? null, start, event.timestamp);
        transaction.started = true;
        transaction.thread = event.slaveProxyId;
        return undefined;
      }
      case 'commit':
        return this.completeTransaction(event, gtids);
      case 'rollback':
        this.transaction = null;
        this.advance(gtids);
        return undefined;
      case 'dml':
        this.warnOnce(
          'DEBEZIUM_STATEMENT_CHANGES',
          'The binlog contains INSERT, UPDATE or DELETE statements instead of rows; the changes they made are not captured. ' +
          'Do not change binlog_format in sessions that write to captured tables',
        );
        return undefined;
      case 'control':
        // An XA transaction was delivered when it was prepared, as in Debezium.
        if (this.transaction?.started !== true) {
          this.transaction = null;
          this.advance(gtids);
        }
        return undefined;
      case 'ddl':
        return this.handleDdl(event, sql, gtids);
    }
  }

  private async handleDdl(event: BinlogEventByTypeName<'Query'>, sql: string, gtids: string | undefined): Promise<void> {
    const { options } = this;
    const changes = this.catalog.apply(sql, event.schema);
    const gtid = event.gtid ?? this.transaction?.gtid ?? null;
    const offset = this.streamOffset(gtid, gtids);
    const position: BinlogEventPosition = {
      filename: this.filename,
      position: event.nextPosition,
      timestamp: event.timestamp,
      gtid,
      thread: event.slaveProxyId,
    };
    // CREATE TABLE ... SELECT is followed by its rows, and only their commit moves the offset past both.
    const continues = opensTransaction(sql);
    const recordOffset = continues ? this.offset : offset;
    if (changes.length > 0) {
      for (const change of changes) if (change.kind === 'table') await this.applyTableChange(change);
      const database = changes.find((change) => change.kind === 'database');
      if (database === undefined || !options.schemaHistoryStoreOnlyCapturedDatabasesDdl || isIncludedDatabase(options, database.database)) {
        await options.schemaHistoryStore.append(Object.freeze({
          source: this.schemaHistorySource(),
          position: offset,
          ...(database === undefined ? {} : { databaseName: database.database }),
          ddl: sql,
          tableChanges: Object.freeze(changes.flatMap((change) => change.kind === 'table' ? this.historyChanges(change) : [])),
          ts_ms: event.timestamp,
        }));
      }
      const stored = this.incremental.withState(recordOffset);
      const records = changes.flatMap((change) => this.schemaChangeRecords(change, changes, sql, position, stored));
      if (records.length > 0) await this.emit(records, 0);
    }
    if (continues) {
      this.transaction ??= newTransaction(gtid, event.nextPosition, event.timestamp);
      this.transaction.started = true;
      this.transaction.thread = event.slaveProxyId;
      return;
    }
    if (this.transaction?.started === true) return;
    this.transaction = null;
    this.offset = offset;
  }

  /** Reads the definition from the server where it could not be derived from the statement. */
  private async applyTableChange(change: Extract<BinlogDdlChange, { kind: 'table' }>): Promise<void> {
    if (change.previous !== undefined) this.incremental.tableChanged(change.previous);
    this.incremental.tableChanged(change);
    if (change.type === 'DROP' || change.resolved) return;
    const table = isStoredSchemaHistoryTable(this.options, change.database, change.name) ||
      isIncludedTable(this.options, change.database, change.name)
      ? await this.readTable(change)
      : null;
    if (table === null) this.catalog.delete(change.database, change.name);
    else this.catalog.set(table);
  }

  private historyChanges(change: Extract<BinlogDdlChange, { kind: 'table' }>): readonly SchemaHistoryTableChange[] {
    const isStored = (table: BinlogTableName): boolean => isStoredSchemaHistoryTable(this.options, table.database, table.name);
    const stored = isStored(change);
    if (!stored) {
      return change.previous !== undefined && isStored(change.previous)
        ? [serializeSchemaHistoryTableChange('DROP', change.previous.database, change.previous.name, null)]
        : [];
    }
    if (change.type === 'TRUNCATE') return [];
    const table = change.type === 'DROP' ? undefined : this.catalog.get(change.database, change.name);
    return [table === undefined
      ? serializeSchemaHistoryTableChange('DROP', change.database, change.name, null)
      : serializeSchemaHistoryTableChange(change.type, change.database, change.name, table, change.previous)];
  }

  private schemaChangeRecords(
    change: BinlogDdlChange,
    changes: readonly BinlogDdlChange[],
    sql: string,
    position: BinlogEventPosition,
    offset: SourceOffset,
  ): readonly SourceRecord[] {
    const { options, factory } = this;
    if (change.kind === 'database') {
      return options.includeSchemaChanges && isIncludedDatabase(options, change.database)
        ? [factory.schemaChange(position, change.database, sql, [], offset)]
        : [];
    }
    if (!isIncludedTable(options, change.database, change.name)) return [];
    const table = this.catalog.get(change.database, change.name) ?? null;
    if (change.type === 'TRUNCATE') {
      return [
        ...(options.includeSchemaChanges ? [factory.schemaChange(position, change.database, sql, [], offset)] : []),
        ...(table === null || options.skippedOperations.has('t')
          ? []
          : [factory.truncated(factory.context(table), position, offset)]),
      ];
    }
    if (!options.includeSchemaChanges) return [];
    // The record of a dropped database already covers its tables.
    if (change.type === 'DROP' && changes.some((other) => other.kind === 'database')) return [];
    if (change.type !== 'DROP' && table === null) return [];
    return [factory.schemaChange(position, change.database, sql, [{
      type: change.type,
      database: change.database,
      name: change.name,
      table: change.type === 'DROP' ? null : table,
    }], offset)];
  }

  private handleTableMap(event: TableMapEvent): Promise<void> | undefined {
    const known = this.tables.get(event.tableId);
    if (known !== undefined && known.context.table === this.catalog.get(event.schemaName, event.tableName) &&
      describesEvent(known.context.table, event)) return undefined;
    return this.tableDefinition(event).then((table) => {
      const context = this.factory.context(table);
      if (this.options.binlogMetadataBasedSchema && context.keyColumns.length === 0) {
        throw new ConnectDataError(
          `Table ${event.schemaName}.${event.tableName} has no primary key; configure message.key.columns or add one`,
        );
      }
      this.tables.set(event.tableId, {
        context,
        captured: isIncludedTable(this.options, event.schemaName, event.tableName),
        signal: isSignalTable(this.options, event.schemaName, event.tableName),
      });
    });
  }

  /** Finds the definition with which the rows after a TABLE_MAP event were written. */
  private async tableDefinition(event: TableMapEvent): Promise<SchemaChangeTable> {
    const name = { database: event.schemaName, name: event.tableName };
    if (this.options.binlogMetadataBasedSchema && !event.hasSelfDescribingMetadata()) {
      throw new ConnectDataError('binlog.metadata.based.schema requires FULL metadata on every TABLE_MAP event');
    }
    const tracked = this.catalog.get(name.database, name.name);
    if (tracked !== undefined && describesEvent(tracked, event)) return tracked;
    const current = await this.readTable(name);
    if (current !== null && describesEvent(current, event)) {
      this.catalog.set(current);
      return current;
    }
    if (event.hasSelfDescribingMetadata()) {
      const table = tableFromEvent(event, tracked ?? current);
      this.catalog.set(table);
      return table;
    }
    throw new ConnectDataError(
      `The definition of ${name.database}.${name.name} at binlog position ${this.filename}:${this.position} is not known, ` +
      'because the table was altered or dropped since. Take a new snapshot, and set binlog_row_metadata=FULL or keep a ' +
      'persistent schema history to avoid this',
    );
  }

  private async readTable(name: BinlogTableName): Promise<SchemaChangeTable | null> {
    return this.withConnection(async (connection) => (await readTables(connection, () => true, {
      includeComments: this.options.includeSchemaComments,
      only: name,
    }))[0]?.table ?? null);
  }

  /** Runs queries beside the binlog stream, trying again while the server cannot be reached. */
  private async withConnection<T>(operation: (connection: BinlogConnection) => Promise<T>): Promise<T> {
    const { reconnect } = this.options;
    for (let attempt = 0; ; attempt++) {
      let connection: BinlogConnection | null = null;
      try {
        connection = await openBinlogConnection(this.options.connection);
        return await operation(connection);
      } catch (error) {
        this.signal.throwIfAborted();
        if (!isRetryableServerError(error) || attempt >= reconnect.maxRetries) throw error;
        await delay(Math.min(reconnect.initialDelayMs * 2 ** Math.min(attempt, 30), reconnect.maxDelayMs), this.signal);
        this.signal.throwIfAborted();
      } finally {
        connection?.destroy();
      }
    }
  }

  private handleRows(
    event: BinlogEventByTypeName<'WriteRows'> | BinlogEventByTypeName<'UpdateRows'> | BinlogEventByTypeName<'DeleteRows'>,
    operation: RowOperation,
    start: number,
  ): Promise<void> | undefined {
    const table = this.tables.get(event.tableId);
    if (table === undefined) throw new ConnectDataError('The binlog contains rows of a table it did not describe');
    const transaction = this.transaction ??= newTransaction(event.gtid ?? null, start, event.timestamp);
    transaction.started = true;
    const emitted = table.captured && !this.options.skippedOperations.has(operation);
    const position: BinlogEventPosition = {
      filename: this.filename,
      position: start,
      timestamp: event.timestamp,
      gtid: event.gtid ?? transaction.gtid,
      thread: transaction.thread,
    };
    const rows: readonly unknown[] = event.rows;
    for (let index = 0; index < rows.length; index++) {
      const row = rows[index] as BinlogRow;
      const before = operation === 'c' ? null : operation === 'u' ? row.before as BinlogRow : row;
      const after = operation === 'd' ? null : operation === 'u' ? row.after as BinlogRow : row;
      if (table.signal) this.collectSignal(transaction, before, after, operation);
      if (table.captured) this.incremental.rowChanged(table.context, before, after);
      if (emitted) transaction.rows.push({ context: table.context, operation, before, after, position, index });
    }
    if (!emitted) return undefined;
    transaction.bytes += event.size;
    transaction.changes += rows.length;
    if (transaction.changes > this.options.maxTransactionEvents) {
      throw new ConnectDataError(`Binlog transaction exceeds maxTransactionEvents=${this.options.maxTransactionEvents}`);
    }
    return transaction.rows.length >= TRANSACTION_CHUNK_ROWS || transaction.bytes >= TRANSACTION_CHUNK_BYTES
      ? this.emitPartially(transaction)
      : undefined;
  }

  private collectSignal(transaction: Transaction, before: BinlogRow | null, after: BinlogRow | null, operation: RowOperation): void {
    if (operation === 'c') {
      const id = signalText(after!.id);
      const type = signalText(after!.type);
      if (id === null || type === null || id.length === 0 || type.length === 0) return;
      transaction.signals.push(Object.freeze({ id, type, data: signalText(after!.data ?? after!.payload) ?? '{}' }));
    } else if (operation === 'd' && this.options.incrementalSnapshotWatermarkingStrategy === 'insert_delete') {
      const id = signalText(before!.id);
      if (id === null || !id.endsWith('-open')) return;
      transaction.signals.push(Object.freeze({
        id: id.replace(/-open$/, '-close'),
        type: 'snapshot-window-close',
        data: signalText(before!.data ?? before!.payload) ?? '{}',
      }));
    }
  }

  /**
   * Delivers the rows of an unfinished transaction, all but the last one. They carry the offset before the transaction,
   * so that a restart repeats it as a whole; the row that is left gets the offset after it.
   */
  private emitPartially(transaction: Transaction): Promise<void> {
    const last = transaction.rows.pop()!;
    const { rows, bytes } = transaction;
    transaction.rows = [last];
    transaction.bytes = 0;
    return this.emit(this.buildRecords(transaction, rows, this.incremental.withState(this.offset)), bytes);
  }

  private buildRecords(transaction: Transaction, rows: readonly PendingRow[], offset: SourceOffset): SourceRecord[] {
    const records: SourceRecord[] = [];
    const metadata = this.options.provideTransactionMetadata;
    if (metadata && !transaction.announced) {
      transaction.announced = true;
      records.push(this.factory.transactionBoundary('BEGIN', this.transactionContext(transaction), transaction.timestamp, offset));
    }
    for (const row of rows) {
      for (const record of this.factory.rowChange(row.context, row.operation, row.before, row.after, row.position, row.index, offset)) {
        if (metadata && record.value instanceof Struct) {
          const table = row.context.collection.identifier;
          const tableOrder = (transaction.recordsByTable.get(table) ?? 0) + 1;
          transaction.recordsByTable.set(table, tableOrder);
          transaction.records++;
          record.value.put('transaction', this.factory.transactionBlock(this.transactionContext(transaction), tableOrder));
        }
        records.push(record);
      }
    }
    return records;
  }

  private transactionContext(transaction: Transaction): TransactionContext {
    return {
      transactionId: transaction.gtid ?? `file=${this.filename},pos=${transaction.position}`,
      totalEventCount: transaction.records,
      perDataCollectionEventCount: transaction.recordsByTable,
    };
  }

  private async completeTransaction(event: AnyBinlogEvent, gtids: string | undefined): Promise<void> {
    const transaction = this.transaction;
    this.transaction = null;
    if (transaction !== null) {
      for (const signal of transaction.signals) await this.serializeSignalOperation(() => this.processTableSignal(signal));
      const offset = this.streamOffset(transaction.gtid, gtids);
      const stored = this.incremental.withState(offset);
      const records = this.buildRecords(transaction, transaction.rows, stored);
      if (this.options.provideTransactionMetadata) {
        records.push(this.factory.transactionBoundary('END', this.transactionContext(transaction), event.timestamp, stored));
      }
      if (records.length > 0) await this.emit(records, transaction.bytes);
    }
    this.advance(gtids, transaction?.gtid);
  }

  /** Moves the offset behind everything read so far. */
  private advance(gtids: string | undefined, gtid: string | null = null): void {
    if (this.filename.length > 0 && this.position >= 4) this.offset = this.streamOffset(gtid, gtids);
  }

  private streamOffset(gtid: string | null, gtids: string | undefined): SourceOffset {
    if (this.filename.length === 0) throw new ConnectDataError('The binlog filename is not known yet');
    return Object.freeze({
      file: this.filename,
      pos: this.position,
      ...(gtid === null ? {} : { gtid }),
      ...(gtids === undefined ? {} : { gtids }),
    });
  }

  private async sendHeartbeat(): Promise<void> {
    const query = this.options.heartbeatActionQuery;
    if (query !== null) {
      try {
        this.heartbeatConnection ??= await openBinlogConnection(this.options.connection);
        await this.heartbeatConnection.query(query);
      } catch (error) {
        this.heartbeatConnection?.destroy();
        this.heartbeatConnection = null;
        this.signal.throwIfAborted();
        this.warnOnce('DEBEZIUM_HEARTBEAT_QUERY', `The heartbeat action query failed: ${asError(error).message}`);
      }
    }
    if (this.offset.file !== undefined) await this.emit([this.factory.heartbeat(this.incremental.withState(this.offset))], 0);
  }

  private serializeSignalOperation(operation: () => Promise<void>): Promise<void> {
    const current = this.signalOperations.then(operation);
    this.signalOperations = current.catch(() => undefined);
    return current;
  }

  /** A signal row anyone can write must not stop capture, so mistakes in it are only reported. */
  private async processTableSignal(signal: DebeziumSignal): Promise<void> {
    const command = parseStandardSignalCommand(signal) ?? undefined;
    try {
      await this.processSignal(signal, command);
    } catch (error) {
      const isWindow = command?.action === 'snapshot-window-open' || command?.action === 'snapshot-window-close';
      if (this.signal.aborted || this.finished || isWindow || isRetryableServerError(error)) throw error;
      warnIgnoredSignal(signal, error);
    }
  }

  private async processSignal(signal: DebeziumSignal, command?: StandardSignalCommand): Promise<void> {
    const parsed = command ?? parseStandardSignalCommand(signal);
    if (parsed === null) return rejectUnreadableSignal(signal);
    switch (parsed.action) {
      case 'execute-snapshot': return this.incremental.execute(signal.id, parsed);
      case 'stop-snapshot': return this.incremental.requestStop(parsed.dataCollections);
      case 'pause-snapshot': return this.incremental.pause();
      case 'resume-snapshot': return this.incremental.resume();
      case 'snapshot-window-open':
      case 'snapshot-window-close': return this.incremental.windowSignal(signal.id, parsed.action);
    }
  }

  private schemaHistorySource(): Readonly<Record<string, unknown>> {
    return Object.freeze({
      version: DEBEZIUM_VERSION,
      connector: this.options.flavor,
      name: this.options.topicPrefix,
      server_id: this.server.serverId,
    });
  }

  private warnOnce(code: string, message: string): void {
    if (this.warnings.has(code)) return;
    this.warnings.add(code);
    process.emitWarning(message, { code });
  }

  private fail(error: Error): void {
    if (this.finished) return;
    this.queue.fail(error);
    this.context?.raiseError(error);
    this.shutdown.abort(error);
  }

  private finish(): void {
    this.finished = true;
    this.queue.finish();
  }
}

function newTransaction(gtid: string | null, position: number, timestamp: number): Transaction {
  return {
    gtid,
    position,
    timestamp,
    thread: null,
    started: false,
    announced: false,
    rows: [],
    bytes: 0,
    changes: 0,
    records: 0,
    recordsByTable: new Map(),
    signals: [],
  };
}

/** Checks a table definition against what a TABLE_MAP event says about the columns. */
function describesEvent(table: SchemaChangeTable, event: TableMapEvent): boolean {
  if (table.columns.length !== event.columnCount) return false;
  if (event.columnNames !== undefined && table.columns.some((column, index) => column.name !== event.columnNames![index])) return false;
  if (event.primaryKey !== undefined && event.columnNames !== undefined &&
    (event.primaryKey.length !== table.primaryKeyColumnNames.length ||
      event.primaryKey.some((column, index) => event.columnNames![column] !== table.primaryKeyColumnNames[index]))) return false;
  return columnTypeCodes(event).every((code, index) => matchesBinlogType(table.columns[index]!.typeName, code));
}

/** Builds a definition from FULL binlog metadata, taking over what the event does not say from a known column. */
function tableFromEvent(event: TableMapEvent, known: SchemaChangeTable | undefined | null): SchemaChangeTable {
  const columns = event.buildColumnSchemas().map((column, index) => {
    const previous = known?.columns.find((candidate) => candidate.name === column.COLUMN_NAME);
    return binlogColumn({
      name: column.COLUMN_NAME,
      columnType: column.COLUMN_TYPE,
      charsetName: column.CHARACTER_SET_NAME,
      optional: previous?.optional ?? !(event.primaryKey?.includes(index) ?? false),
      autoIncremented: previous?.autoIncremented ?? false,
      generated: previous?.generated ?? false,
      comment: previous?.comment ?? null,
      defaultValueExpression: null,
    }, index + 1);
  });
  return Object.freeze({
    database: event.schemaName,
    name: event.tableName,
    defaultCharsetName: known?.defaultCharsetName ?? null,
    primaryKeyColumnNames: Object.freeze((event.primaryKey ?? []).map((index) => columns[index]!.name)),
    columns: Object.freeze(columns),
    comment: known?.comment ?? null,
  });
}

/** Describes a table to the binlog client in the form of the INFORMATION_SCHEMA rows it would read itself. */
function columnSchemas(table: SchemaChangeTable): readonly ColumnSchema[] {
  return table.columns.map((column) => ({
    COLUMN_NAME: column.name,
    COLLATION_NAME: null,
    CHARACTER_SET_NAME: column.charsetName ?? null,
    COLUMN_COMMENT: '',
    COLUMN_TYPE: column.typeExpression ?? column.typeName,
    // Given as lists because the client would split labels that contain a comma.
    ...(column.typeName === 'enum' ? { ENUM_VALUES: [...column.enumValues ?? []] } : {}),
    ...(column.typeName === 'set' ? { SET_VALUES: [...column.enumValues ?? []] } : {}),
  }));
}

function isIncompleteSnapshotOffset(offset: SourceOffset): boolean {
  return offset.snapshot === true || offset.snapshot === 'true' ||
    offset.snapshot === 'first' || offset.snapshot === 'first_in_data_collection';
}

/** Keeps the position of an offset without the state of a snapshot. */
function streamingOffset(offset: SourceOffset): SourceOffset {
  const { file, pos, gtid, gtids } = offset;
  return Object.freeze({
    file,
    pos,
    ...(gtid == null ? {} : { gtid }),
    ...(gtids == null ? {} : { gtids }),
  });
}

function offsetStartOptions(offset: SourceOffset, ignoreGtids: boolean): BinlogStartOptions {
  if (!ignoreGtids && typeof offset.gtids === 'string' && offset.gtids.length > 0) return { gtidSet: offset.gtids };
  const { file, pos } = offset;
  if (typeof file !== 'string' || file.length === 0) throw new ConnectDataError('Saved binlog offset is missing its filename');
  const position = typeof pos === 'number' || typeof pos === 'bigint' || typeof pos === 'string' ? Number(pos) : NaN;
  if (!Number.isSafeInteger(position) || position < 4) throw new ConnectDataError('Saved binlog offset has an invalid position');
  return { filename: file, position };
}

function signalText(value: unknown): string | null {
  if (typeof value === 'string') return value;
  if (typeof value === 'number' || typeof value === 'bigint') return String(value);
  if (value instanceof Uint8Array) return Buffer.from(value).toString('utf8');
  return null;
}

async function delay(milliseconds: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted) return;
  await new Promise<void>((resolve) => {
    const done = (): void => {
      clearTimeout(timer);
      signal.removeEventListener('abort', done);
      resolve();
    };
    const timer = setTimeout(done, milliseconds);
    signal.addEventListener('abort', done, { once: true });
  });
}

function asError(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error));
}
