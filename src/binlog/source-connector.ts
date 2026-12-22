import { isDeepStrictEqual } from 'node:util';
import { optionalDependency } from '../core/optional-dependency.js';
import type { createConnection } from 'mysql2/promise';
import type { ConnectionOptions, RowDataPacket } from 'mysql2';
import type ZongJi from '@vlasky/zongji';
import type { AnyBinlogEvent, BinlogEventByTypeName, ColumnSchema, TableMapEntry } from '@vlasky/zongji';
import type {
  ConnectorConfig,
  ConnectorContext,
  SourceConnector,
  SourceOffset,
  SourcePartition,
  SourceTask,
  SourceTaskContext,
} from '../connect/connector.js';
import { ConnectDataError, Schema, Struct, type SchemaFieldDefinition } from '../connect/data.js';
import { Envelope } from '../connect/envelope.js';
import { SourceRecord } from '../connect/record.js';
import { SchemaChangeRecordBuilder, type SchemaChangeTable } from '../connect/schema-change.js';
import { TransactionStructMaker, type TransactionContext } from '../connect/transaction.js';
import { createSnapshotterForMode, type Snapshotter, type SnapshotterProperties } from '../connect/snapshotter.js';
import { IncrementalSnapshotContext } from '../connect/incremental-snapshot.js';
import { parseStandardSignalCommand, type DebeziumSignal, type StandardSignalCommand } from '../connect/signals.js';
import {
  FileSchemaHistoryStore,
  MemorySchemaHistoryStore,
  parseSchemaHistoryTableId,
  quoteSchemaHistoryTableId,
  type SchemaHistoryRecord,
  type SchemaHistoryStore,
  type SchemaHistoryTableChange,
  type SchemaHistoryTableSchema,
} from '../connect/schema-history.js';
import { ColumnMappers } from '../relational/column-mappers.js';
import { CustomConverterFactoryRegistry, CustomConverterRegistry } from '../relational/custom-converters.js';
import { buildRelationalFieldSchema, convertRelationalValue, type CustomConverter } from '../relational/index.js';
import { augmentSourceRecordKey, DefaultTopicNamingStrategy, dataCollectionId, type TopicNamingStrategy } from '../relational/topic-naming-strategy.js';

const optionalMysql2Promise = optionalDependency<typeof import('mysql2/promise')>('mysql2/promise');
const optionalVlaskyZongji = optionalDependency<typeof import('@vlasky/zongji')>('@vlasky/zongji');

export type BinlogConnectorFlavor = 'mysql' | 'mariadb';

const SYSTEM_DATABASES = new Set(['information_schema', 'mysql', 'performance_schema', 'sys']);

export interface BinlogSourceConnectorOptions {
  readonly connection: ConnectionOptions;
  readonly serverId: number;
  readonly topicPrefix: string;
  readonly topicNamingStrategy?: TopicNamingStrategy;
  readonly snapshotMode?: 'initial' | 'initial_only' | 'always' | 'no_data' | 'never' | 'when_needed' | 'recovery' | 'configuration_based' | 'custom';
  readonly snapshotter?: Snapshotter;
  readonly snapshotterProperties?: SnapshotterProperties;
  readonly snapshotFetchSize?: number;
  readonly databaseIncludeList?: readonly string[];
  readonly databaseExcludeList?: readonly string[];
  readonly tableIncludeList?: readonly string[];
  readonly tableExcludeList?: readonly string[];
  readonly tombstonesOnDelete?: boolean;
  readonly includeSchemaChanges?: boolean;
  readonly includeSchemaComments?: boolean;
  readonly binlogMetadataBasedSchema?: boolean;
  readonly messageKeyColumns?: string;
  readonly provideTransactionMetadata?: boolean;
  readonly ignoreGtidOnRecovery?: boolean;
  readonly maxTransactionEvents?: number;
  readonly maxBufferedTransactions?: number;
  readonly reconnect?: {
    readonly initialDelayMs?: number;
    readonly maxDelayMs?: number;
    readonly maxRetries?: number;
  };
  readonly signalDataCollectionList?: readonly string[];
  readonly incrementalSnapshotChunkSize?: number;
  readonly incrementalSnapshotWatermarkingStrategy?: 'insert_insert' | 'insert_delete';
  readonly customConverters?: readonly CustomConverter[];
  readonly customConverterFactoryRegistry?: CustomConverterFactoryRegistry;
  readonly columnMappers?: ColumnMappers;
  readonly schemaHistoryStore?: SchemaHistoryStore;
  readonly schemaHistoryFilePath?: string;
  readonly schemaHistoryStoreOnlyCapturedTablesDdl?: boolean;
  readonly schemaHistoryStoreOnlyCapturedDatabasesDdl?: boolean;
}

export type MySqlSourceConnectorOptions = BinlogSourceConnectorOptions;
export type MariaDbSourceConnectorOptions = BinlogSourceConnectorOptions;

interface NormalizedBinlogOptions {
  readonly flavor: BinlogConnectorFlavor;
  readonly connection: ConnectionOptions;
  readonly serverId: number;
  readonly topicPrefix: string;
  readonly topicNamingStrategy: TopicNamingStrategy;
  readonly snapshotMode: 'initial' | 'initial_only' | 'always' | 'no_data' | 'never' | 'when_needed' | 'recovery' | 'configuration_based' | 'custom';
  readonly snapshotter: Snapshotter;
  readonly snapshotFetchSize: number;
  readonly databaseInclude: readonly RegExp[] | null;
  readonly databaseExclude: readonly RegExp[] | null;
  readonly tableInclude: readonly RegExp[] | null;
  readonly tableExclude: readonly RegExp[] | null;
  readonly tombstonesOnDelete: boolean;
  readonly includeSchemaChanges: boolean;
  readonly includeSchemaComments: boolean;
  readonly binlogMetadataBasedSchema: boolean;
  readonly messageKeyColumns: readonly MessageKeyColumnMapping[];
  readonly provideTransactionMetadata: boolean;
  readonly ignoreGtidOnRecovery: boolean;
  readonly maxTransactionEvents: number;
  readonly maxBufferedTransactions: number;
  readonly reconnect: {
    readonly initialDelayMs: number;
    readonly maxDelayMs: number;
    readonly maxRetries: number;
  };
  readonly signalDataCollections: readonly BinlogSignalDataCollection[];
  readonly incrementalSnapshotChunkSize: number;
  readonly incrementalSnapshotWatermarkingStrategy: 'insert_insert' | 'insert_delete';
  readonly customConverters: readonly CustomConverter[];
  readonly customConverterFactoryRegistry: CustomConverterFactoryRegistry;
  readonly columnMappers: ColumnMappers | null;
  readonly schemaHistoryStore: SchemaHistoryStore;
  readonly schemaHistoryStoreOnlyCapturedTablesDdl: boolean;
  readonly schemaHistoryStoreOnlyCapturedDatabasesDdl: boolean;
}

interface BinlogSignalDataCollection {
  readonly database: string;
  readonly table: string;
  readonly identifier: string;
}

interface MessageKeyColumnMapping {
  readonly tablePattern: RegExp;
  readonly columnNames: readonly string[];
}

interface VariableRow extends RowDataPacket {
  Variable_name: string;
  Value: string;
}

interface PrimaryKeyRow extends RowDataPacket {
  TABLE_SCHEMA: string;
  TABLE_NAME: string;
  COLUMN_NAME: string;
}

interface SnapshotTableRow extends RowDataPacket {
  TABLE_SCHEMA: string;
  TABLE_NAME: string;
  TABLE_COMMENT: string;
  DEFAULT_CHARACTER_SET_NAME: string | null;
}

interface SnapshotColumnRow extends RowDataPacket {
  TABLE_SCHEMA: string;
  TABLE_NAME: string;
  COLUMN_NAME: string;
  DATA_TYPE: string;
  COLUMN_TYPE: string;
  CHARACTER_MAXIMUM_LENGTH: number | string | null;
  NUMERIC_PRECISION: number | string | null;
  NUMERIC_SCALE: number | string | null;
  DATETIME_PRECISION: number | string | null;
  ORDINAL_POSITION: number | string;
  IS_NULLABLE: 'YES' | 'NO';
  COLUMN_DEFAULT: string | null;
  EXTRA: string;
  GENERATION_EXPRESSION: string;
  COLUMN_KEY: string;
  COLLATION_NAME: string | null;
  CHARACTER_SET_NAME: string | null;
  COLUMN_COMMENT: string;
}

interface BinlogStatusRow extends RowDataPacket {
  File: string;
  Position: number | string;
}

interface BinlogFileRow extends RowDataPacket {
  Log_name: string;
  File_size: number | string;
}

interface GtidResumeCheckRow extends RowDataPacket {
  resumable: number | string | boolean;
}

interface SourceServerState {
  readonly serverId: number;
  readonly primaryKeys: Map<string, readonly string[]>;
  readonly schemaTables: Map<string, SchemaChangeTable>;
  readonly savedPositionAvailable: boolean | null;
}

interface BinlogCoordinates {
  readonly filename: string;
  readonly position: number;
}

interface InitialSnapshotState extends BinlogCoordinates {
  readonly connection: Awaited<ReturnType<typeof createConnection>>;
  readonly tables: readonly SnapshotBinlogTable[];
  readonly historyTables: readonly SnapshotBinlogTable[];
}

interface PendingSnapshotRecord {
  readonly table: BinlogTable;
  readonly row: Readonly<Record<string, unknown>>;
}

interface BinlogRecordMetadata extends BinlogCoordinates {
  readonly timestamp: number;
  readonly gtid: string | null;
  readonly snapshot?: string;
  readonly sourceOffset: SourceOffset;
}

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
    return '0.1.0';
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

class BinlogSourceTask implements SourceTask {
  private readonly batches: RecordBatchQueue;
  private readonly snapshotBatches: RecordBatchQueue;
  private readonly shutdown = new AbortController();
  private context: SourceTaskContext | null = null;
  private client: ZongJi | null = null;
  private currentFilename: string | null = null;
  private currentTransactionId: string | null = null;
  private transactionStartPosition: number | null = null;
  private transactionStartTimestamp: number | null = null;
  private transactionRecords: SourceRecord[] = [];
  private transactionSignals: DebeziumSignal[] = [];
  private readonly transactionStructMaker = new TransactionStructMaker();
  private readonly schemaChangeBuilder: SchemaChangeRecordBuilder;
  private readonly binlogPrimaryKeys = new Map<string, readonly string[]>();
  private serverState: SourceServerState | null = null;
  private finished = false;
  private started = false;
  private readonly partition: SourcePartition;
  private abortListener: (() => void) | null = null;
  private taskSignal: AbortSignal | null = null;
  private snapshotConnection: Awaited<ReturnType<typeof createConnection>> | null = null;
  private snapshotRun: Promise<void> | null = null;
  private incrementalSnapshotConnection: Awaited<ReturnType<typeof createConnection>> | null = null;
  private incrementalSnapshotRun: Promise<void> | null = null;
  private incrementalContext = createBinlogIncrementalSnapshotContext();
  private readonly incrementalWindow = new Map<string, Readonly<Record<string, unknown>>>();
  private readonly incrementalChangedKeys = new Set<string>();
  private incrementalWindowCollection: string | null = null;
  private incrementalWindowTable: SnapshotBinlogTable | null = null;
  private incrementalWindowKeyColumns: readonly string[] = Object.freeze([]);
  private incrementalWindowSignalMetadata: Readonly<Record<string, string>> | null = null;
  private readonly watermarkWaiters = new Map<string, () => void>();
  private signalOperations: Promise<void> = Promise.resolve();
  private lastCommittedOffset: SourceOffset | null = null;
  private eventProcessing: Promise<void> = Promise.resolve();
  private binlogResumeOptions: ReturnType<typeof offsetStartOptions> | null = null;
  private reconnecting = false;
  private reconnectOperation: Promise<void> | null = null;

  constructor(
    private readonly options: NormalizedBinlogOptions,
    private readonly customConverters: CustomConverterRegistry,
    private readonly columnMappers: ColumnMappers,
  ) {
    this.batches = new RecordBatchQueue(options.maxBufferedTransactions);
    this.snapshotBatches = new RecordBatchQueue(options.maxBufferedTransactions);
    this.partition = Object.freeze({ server: options.topicPrefix });
    this.schemaChangeBuilder = new SchemaChangeRecordBuilder(options.flavor, sourceInfoSchema(options.flavor));
  }

  async start(_config: ConnectorConfig, context: SourceTaskContext): Promise<void> {
    if (this.started) throw new ConnectDataError('Binlog source task can only start once');
    this.started = true;
    this.context = context;
    this.taskSignal = AbortSignal.any([context.signal, this.shutdown.signal]);
    if (this.taskSignal.aborted) return this.finish();

    try {
      const previousOffset = await context.offsets.getOffset(this.partition);
      const schemaHistory = await this.options.schemaHistoryStore.load();
      this.serverState = await inspectServer(this.options, previousOffset);
      if (previousOffset !== null && schemaHistory.length > 0) {
        this.restoreSchemaHistory(schemaHistory, previousOffset);
      }
      if (previousOffset !== null) this.incrementalContext = createBinlogIncrementalSnapshotContext(previousOffset);
      if (this.options.snapshotMode === 'recovery' && previousOffset !== null &&
        isIncompleteSnapshotOffset(previousOffset)) {
        throw new ConnectDataError('MySQL and MariaDB recovery mode requires a completed snapshot checkpoint');
      }
      const snapshotData = this.shouldTakeSnapshot(previousOffset);
      const snapshotSchema = this.options.snapshotter.shouldSnapshotSchema(
        previousOffset !== null,
        previousOffset !== null && isIncompleteSnapshotOffset(previousOffset),
      );
      if (snapshotData || snapshotSchema) {
        const snapshot = await this.beginInitialSnapshot(this.taskSignal, true);
        this.snapshotConnection = snapshot.connection;
        this.installSnapshotSchema(snapshot.historyTables);
        await this.recordSnapshotSchemaHistory(snapshot);
        if (this.options.snapshotter.shouldStream()) {
          await this.startBinlog({ filename: snapshot.filename, position: snapshot.position });
          this.startPendingIncrementalSnapshot();
        }
        this.snapshotRun = this.emitInitialSnapshot(snapshot, snapshotData, snapshotSchema).catch((error: unknown) => {
          if (!this.taskSignal?.aborted) this.fail(asError(error));
        }).finally(() => {
          this.snapshotBatches.finish();
          if (!this.options.snapshotter.shouldStream()) this.finish();
        });
      } else {
        this.snapshotBatches.finish();
        if (!this.options.snapshotter.shouldStream()) {
          this.finish();
          return;
        }
        await this.startBinlog(offsetStartOptions(
          previousOffset,
          this.options.snapshotMode === 'recovery' && this.options.ignoreGtidOnRecovery,
        ));
        this.startPendingIncrementalSnapshot();
      }
    } catch (error) {
      this.client?.stop();
      if (this.taskSignal.aborted) {
        this.cancelSnapshotConnection();
        await this.options.schemaHistoryStore.close?.().catch(() => undefined);
        this.finish();
        return;
      }
      await this.closeSnapshotConnection();
      await this.options.schemaHistoryStore.close?.().catch(() => undefined);
      throw error;
    }
  }

  poll(): Promise<readonly SourceRecord[] | null> {
    if (!this.started) throw new ConnectDataError('Binlog source task has not started');
    return this.pollNextBatch();
  }

  isFinished(): boolean {
    return this.finished;
  }

  handleSignal(signal: DebeziumSignal, command?: StandardSignalCommand): Promise<void> {
    return this.serializeSignalOperation(() => this.processSignal(signal, command));
  }

  async stop(): Promise<void> {
    if (this.abortListener !== null) {
      this.taskSignal?.removeEventListener('abort', this.abortListener);
      this.abortListener = null;
    }
    this.shutdown.abort(new Error('Binlog source task stopped'));
    this.client?.stop();
    this.finish();
    this.cancelSnapshotConnection();
    this.closeIncrementalSnapshotConnection();
    await this.eventProcessing;
    await this.reconnectOperation?.catch(() => undefined);
    await this.snapshotRun?.catch(() => undefined);
    await this.incrementalSnapshotRun?.catch(() => undefined);
    await this.options.schemaHistoryStore.close?.();
  }

  private async pollNextBatch(): Promise<readonly SourceRecord[] | null> {
    const signal = this.taskSignal ?? this.context!.signal;
    const snapshotBatch = await this.snapshotBatches.take(signal);
    if (snapshotBatch !== null) return snapshotBatch;
    return this.batches.take(signal);
  }

  private shouldTakeSnapshot(offset: SourceOffset | null): boolean {
    const snapshotInProgress = offset !== null && isIncompleteSnapshotOffset(offset);
    const shouldSnapshotData = this.options.snapshotter.shouldSnapshotData(offset !== null, snapshotInProgress);
    if (this.options.snapshotMode === 'when_needed') {
      return shouldSnapshotData || this.serverState?.savedPositionAvailable === false;
    }
    return shouldSnapshotData;
  }

  private async startBinlog(startOptions: ReturnType<typeof offsetStartOptions>): Promise<void> {
    const signal = this.taskSignal!;
    const client = new optionalVlaskyZongji.default(this.options.connection);
    this.client = client;
    this.binlogResumeOptions ??= startOptions;
    let ready = false;
    client.on('binlog', (event) => {
      if (this.client !== client || this.reconnecting) return;
      // The client's GTID set can advance while earlier events await processing.
      const gtids = client.gtidSet;
      this.eventProcessing = this.eventProcessing.then(async () => {
        if (this.finished) return;
        await this.handleEvent(event, gtids);
      }).catch((error: unknown) => this.fail(asError(error)));
    });
    client.on('error', (error) => {
      if (!ready || this.client !== client || signal.aborted || this.finished) return;
      if (isRetryableBinlogConnectionError(error)) this.beginBinlogReconnect(client, error);
      else this.fail(error);
    });
    client.on('stopped', () => {
      if (ready && this.client === client && !signal.aborted && !this.finished) {
        this.beginBinlogReconnect(client, new Error('Binlog connection stopped unexpectedly'));
      }
    });
    if (this.abortListener !== null) signal.removeEventListener('abort', this.abortListener);
    this.abortListener = () => {
      this.client?.stop();
      this.finish();
    };
    signal.addEventListener('abort', this.abortListener, { once: true });

    try {
      await new Promise<void>((resolve, reject) => {
        const cleanup = () => signal.removeEventListener('abort', onAbort);
        const onAbort = () => {
          client.removeListener('ready', onReady);
          client.removeListener('error', onStartError);
          reject(signal.reason instanceof Error ? signal.reason : new Error('Binlog task stopped'));
        };
        const onReady = () => {
          cleanup();
          client.removeListener('error', onStartError);
          ready = true;
          this.reconnecting = false;
          const filename = client.get('filename');
          const position = client.get('position');
          if (startOptions.startAtEnd && typeof filename === 'string' && typeof position === 'number') {
            this.binlogResumeOptions = { filename, position };
          }
          resolve();
        };
        const onStartError = (error: Error) => {
          cleanup();
          client.removeListener('ready', onReady);
          reject(error);
        };
        signal.addEventListener('abort', onAbort, { once: true });
        client.once('ready', onReady);
        client.once('error', onStartError);
        try {
          client.start({
            serverId: this.options.serverId,
            includeEvents: [
              'format',
              'rotate',
              'previousgtids',
              'mariadbgtidlist',
              'gtid',
              'anonymousgtid',
              'mariadbgtid',
              'query',
              'xid',
              'tablemap',
              'writerows',
              'updaterows',
              'deleterows',
              'heartbeat',
              'transactionpayload',
              'partialupdaterows',
            ],
            ...startOptions,
          });
          if (signal.aborted) onAbort();
        } catch (error) {
          cleanup();
          client.removeListener('ready', onReady);
          client.removeListener('error', onStartError);
          reject(asError(error));
        }
      });
    } catch (error) {
      if (this.client === client) this.client = null;
      client.stop();
      throw error;
    }
    const filename = client.get('filename');
    if (typeof filename === 'string') this.currentFilename = filename;
  }

  private beginBinlogReconnect(client: ZongJi, error: Error): void {
    if (this.reconnecting || this.finished || this.taskSignal?.aborted) return;
    this.reconnecting = true;
    this.client = null;
    client.stop();
    let operation: Promise<void>;
    operation = this.reconnectBinlog(error).catch((failure: unknown) => {
      if (!this.taskSignal?.aborted) this.fail(asError(failure));
    }).finally(() => {
      if (this.reconnectOperation === operation) this.reconnectOperation = null;
    });
    this.reconnectOperation = operation;
  }

  private async reconnectBinlog(initialError: Error): Promise<void> {
    const signal = this.taskSignal!;
    await this.eventProcessing;
    this.resetTransaction();
    let error = initialError;
    for (let attempt = 0; !signal.aborted; attempt++) {
      if (attempt >= this.options.reconnect.maxRetries) {
        throw new ConnectDataError(`Binlog reconnect failed after ${attempt} attempts`, { cause: error });
      }
      const delayMs = Math.min(
        this.options.reconnect.initialDelayMs * (2 ** Math.min(attempt, 30)),
        this.options.reconnect.maxDelayMs,
      );
      await delay(delayMs, signal);
      if (signal.aborted) return;
      try {
        const resume = this.binlogResumeOptions;
        if (resume === null) throw new ConnectDataError('Binlog has no safe resume position');
        await this.startBinlog(resume);
        return;
      } catch (failure) {
        if (signal.aborted) return;
        error = asError(failure);
        if (!isRetryableBinlogConnectionError(error)) throw error;
      }
    }
  }

  private async beginInitialSnapshot(signal: AbortSignal, includeDdl = this.options.includeSchemaChanges): Promise<InitialSnapshotState> {
    const connection = await optionalMysql2Promise.createConnection(this.options.connection);
    this.snapshotConnection = connection;
    let globalLockAcquired = false;
    try {
      if (signal.aborted) throw signal.reason;
      await connection.query('SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ');
      await connection.query("SET SESSION time_zone = '+00:00'");
      await connection.query('FLUSH TABLES WITH READ LOCK');
      globalLockAcquired = true;

      const coordinates = await readBinlogCoordinates(connection);
      const historyTables = await this.readSnapshotTables(connection, signal, includeDdl);
      const tables = historyTables.filter((table) => this.includes(table.database, table.name));
      if (signal.aborted) throw signal.reason;

      await connection.query('START TRANSACTION WITH CONSISTENT SNAPSHOT');
      await connection.query('UNLOCK TABLES');
      globalLockAcquired = false;
      return { connection, ...coordinates, tables, historyTables };
    } catch (error) {
      if (globalLockAcquired) {
        await connection.query('UNLOCK TABLES').catch(() => undefined);
      }
      await connection.rollback().catch(() => undefined);
      await connection.end().catch(() => undefined);
      if (this.snapshotConnection === connection) this.snapshotConnection = null;
      throw error;
    }
  }

  private async readSnapshotTables(
    connection: Awaited<ReturnType<typeof createConnection>>,
    signal: AbortSignal,
    includeDdl = this.options.includeSchemaChanges,
  ): Promise<readonly SnapshotBinlogTable[]> {
    return readCapturedTables(connection, this.options, signal, includeDdl);
  }

  private async emitInitialSnapshot(
    snapshot: InitialSnapshotState,
    snapshotData = true,
    snapshotSchema = true,
  ): Promise<void> {
    const signal = this.taskSignal!;
    let pending: PendingSnapshotRecord | null = null;
    let batch: SourceRecord[] = [];
    let committed = false;
    try {
      if (snapshotSchema && this.options.includeSchemaChanges && snapshot.tables.length > 0) {
        const timestamp = Date.now();
        const schemaChanges = snapshot.tables.map((table, index) => {
          const snapshotMarker = !snapshotData && index === snapshot.tables.length - 1 ? 'last' : 'true';
          const sourceOffset: SourceOffset = Object.freeze({
            file: snapshot.filename,
            pos: snapshot.position,
            row: 0,
            snapshot: snapshotMarker,
          });
          return this.buildSchemaChangeRecord({
            filename: snapshot.filename,
            position: snapshot.position,
            timestamp,
            gtid: null,
            sourceOffset,
            snapshot: snapshotMarker,
          }, table.database, table.ddl ?? null, [{
            type: 'CREATE',
            database: table.database,
            name: table.name,
            table: table.schemaTable,
          }]);
        });
        await this.pushSnapshotBatch(schemaChanges, signal);
      }
      if (snapshotData) for (const table of snapshot.tables) {
        let offset = 0;
        while (true) {
          if (signal.aborted) throw signal.reason;
          const sql = `SELECT * FROM ${quoteIdentifier(table.database)}.${quoteIdentifier(table.name)} ` +
            'LIMIT ? OFFSET ?';
          const [rows] = await snapshot.connection.query<RowDataPacket[]>(
            sql,
            [this.options.snapshotFetchSize, offset],
          );
          if (rows.length === 0) break;
          for (const row of rows) {
            if (pending !== null) {
              batch.push(this.toSnapshotRecord(pending.table, pending.row, snapshot, 'true'));
              pending = null;
              if (batch.length >= this.options.snapshotFetchSize) {
                await this.pushSnapshotBatch(batch, signal);
                batch = [];
              }
            }
            pending = { table, row: row as Readonly<Record<string, unknown>> };
          }
          offset += rows.length;
          if (rows.length < this.options.snapshotFetchSize) break;
        }
      }

      if (batch.length > 0) {
        await this.pushSnapshotBatch(batch, signal);
        batch = [];
      }
      if (signal.aborted) throw signal.reason;
      await snapshot.connection.commit();
      committed = true;
      if (pending !== null) {
        await this.pushSnapshotBatch(
          [this.toSnapshotRecord(pending.table, pending.row, snapshot, 'last')],
          signal,
        );
      }
    } finally {
      if (!committed) await snapshot.connection.rollback().catch(() => undefined);
      await snapshot.connection.end().catch(() => undefined);
      if (this.snapshotConnection === snapshot.connection) this.snapshotConnection = null;
    }
  }

  private async pushSnapshotBatch(batch: readonly SourceRecord[], signal: AbortSignal): Promise<void> {
    const pushed = await this.snapshotBatches.pushAsync(batch, signal);
    if (!pushed && !signal.aborted) {
      throw new ConnectDataError('MySQL initial snapshot queue closed before all records were delivered');
    }
  }

  private async closeSnapshotConnection(): Promise<void> {
    const connection = this.snapshotConnection;
    if (connection === null) return;
    this.snapshotConnection = null;
    await connection.rollback().catch(() => undefined);
    await connection.end().catch(() => undefined);
  }

  private cancelSnapshotConnection(): void {
    const connection = this.snapshotConnection;
    if (connection === null) return;
    this.snapshotConnection = null;
    connection.destroy();
  }

  private async handleEvent(event: AnyBinlogEvent, gtids: string | undefined): Promise<void> {
    if (this.finished) return;
    try {
      switch (event.getTypeName()) {
        case 'Rotate':
          this.currentFilename = (event as BinlogEventByTypeName<'Rotate'>).binlogName;
          return;
        case 'Gtid':
        case 'AnonymousGtid':
        case 'MariadbGtid':
          this.currentTransactionId = event.gtid ?? null;
          this.transactionStartPosition = event.nextPosition;
          this.transactionStartTimestamp = event.timestamp;
          return;
        case 'Query':
          await this.handleQuery(event as BinlogEventByTypeName<'Query'>, gtids);
          return;
        case 'TableMap':
          this.handleTableMap(event as BinlogEventByTypeName<'TableMap'>);
          return;
        case 'WriteRows':
          this.handleWriteRows(event as BinlogEventByTypeName<'WriteRows'>);
          return;
        case 'UpdateRows':
          this.handleUpdateRows(event as BinlogEventByTypeName<'UpdateRows'>);
          return;
        case 'DeleteRows':
          this.handleDeleteRows(event as BinlogEventByTypeName<'DeleteRows'>);
          return;
        case 'Xid':
          await this.completeTransaction(event, gtids);
          return;
        case 'TransactionPayload':
          throw new ConnectDataError(
            'MySQL binlog transaction compression is enabled, but the installed binlog client cannot decode it',
          );
        case 'PartialUpdateRows':
          throw new ConnectDataError(
            'MySQL partial JSON row images are enabled, but the installed binlog client cannot decode them',
          );
        case 'Unknown':
          throw new ConnectDataError('The binlog client received an event type it cannot decode');
        default:
          return;
      }
    } catch (error) {
      this.fail(asError(error));
    }
  }

  private handleTableMap(event: BinlogEventByTypeName<'TableMap'>): void {
    if (!this.includes(event.schemaName, event.tableName)) return;
    if (this.options.binlogMetadataBasedSchema && !event.hasSelfDescribingMetadata()) {
      throw new ConnectDataError(
        'binlog.metadata.based.schema requires FULL metadata on every TABLE_MAP event',
      );
    }
    const tableMap = event.tableMap[event.tableId];
    const columnNames = tableMap?.columnSchemas.map((column) => column.COLUMN_NAME) ?? event.columnNames;
    if (columnNames === undefined || columnNames.length !== event.columnCount) {
      if (this.options.binlogMetadataBasedSchema) {
        throw new ConnectDataError(
          'Binlog metadata for ' + event.schemaName + '.' + event.tableName + ' is incomplete; binlog_row_metadata=FULL is required',
        );
      }
      return;
    }

    const configuredKeyColumns = resolveMessageKeyColumns(
      this.options.messageKeyColumns,
      this.options.topicPrefix,
      event.schemaName,
      event.tableName,
      columnNames,
    );
    const metadataKeyColumns = event.primaryKey?.map((index) => columnNames[index]).filter(
      (name): name is string => name !== undefined,
    );
    if (this.options.binlogMetadataBasedSchema && event.primaryKey !== undefined &&
      metadataKeyColumns?.length !== event.primaryKey.length) {
      throw new ConnectDataError(
        'Binlog primary-key metadata for ' + event.schemaName + '.' + event.tableName + ' is incomplete',
      );
    }
    const keyColumns = configuredKeyColumns ?? (
      this.options.binlogMetadataBasedSchema ? metadataKeyColumns : undefined
    );

    if (this.options.binlogMetadataBasedSchema && (keyColumns === undefined || keyColumns.length === 0)) {
      throw new ConnectDataError(
        'Table ' + event.schemaName + '.' + event.tableName +
        ' has no primary key in binlog metadata; configure message.key.columns or add a primary key',
      );
    }
    if (keyColumns !== undefined && keyColumns.length > 0) {
      this.binlogPrimaryKeys.set(tableKey(event.schemaName, event.tableName), Object.freeze([...keyColumns]));
    } else {
      this.binlogPrimaryKeys.delete(tableKey(event.schemaName, event.tableName));
    }
  }

  private async handleQuery(event: BinlogEventByTypeName<'Query'>, gtids: string | undefined): Promise<void> {
    const sql = event.query.trim().replace(/;+\s*$/, '');
    const query = sql.toUpperCase();
    if (/^(?:BEGIN|START\s+TRANSACTION)(?:\s|$)/.test(query)) {
      this.currentTransactionId = event.gtid ?? this.currentTransactionId;
      this.transactionStartPosition = event.nextPosition;
      this.transactionStartTimestamp = event.timestamp;
      return;
    }
    if (query === 'COMMIT') {
      await this.completeTransaction(event, gtids);
      return;
    }
    if (query === 'ROLLBACK') {
      this.resetTransaction();
      return;
    }
    const changes = parseBinlogDdl(sql, event.schema);
    if (changes.length === 0) return;

    const tableChanges = changes.filter(
      (change): change is Extract<BinlogDdlChange, { kind: 'table' }> => change.kind === 'table',
    );
    if (tableChanges.length > 0) await this.refreshSchemaMetadata(tableChanges);

    const metadata: BinlogRecordMetadata = {
      filename: this.currentFilename ?? '',
      position: event.nextPosition,
      timestamp: event.timestamp,
      gtid: event.gtid ?? this.currentTransactionId,
      sourceOffset: Object.freeze({
        file: this.currentFilename ?? '',
        pos: event.nextPosition,
        row: 0,
        ...(event.gtid === undefined ? {} : { gtid: event.gtid }),
        ...(gtids === undefined ? {} : { gtids }),
      }),
    };
    if (metadata.filename.length === 0) {
      throw new ConnectDataError('Binlog filename is not available for schema change tracking');
    }

    const historyChanges = this.schemaHistoryChanges(tableChanges);
    const databaseChange = changes.find(
      (change): change is Extract<BinlogDdlChange, { kind: 'database' }> => change.kind === 'database',
    );
    const storeDatabaseDdl = databaseChange === undefined ||
      !this.options.schemaHistoryStoreOnlyCapturedDatabasesDdl ||
      this.includesDatabase(databaseChange.database);
    if (storeDatabaseDdl) {
      const historyRecord: SchemaHistoryRecord = Object.freeze({
        source: this.schemaHistorySource(),
        position: metadata.sourceOffset,
        ...(databaseChange === undefined ? {} : { databaseName: databaseChange.database }),
        ddl: sql,
        tableChanges: Object.freeze(historyChanges),
        ts_ms: event.timestamp,
      });
      await this.options.schemaHistoryStore.append(historyRecord);
    }
    if (!this.options.includeSchemaChanges) {
      this.rememberBinlogPosition(event.nextPosition);
      return;
    }

    const records: SourceRecord[] = [];
    for (const change of changes) {
      if (change.kind === 'database') {
        if (!this.includesDatabase(change.database)) continue;
        records.push(this.buildSchemaChangeRecord(metadata, change.database, sql, []));
        continue;
      }

      if (!this.includes(change.database, change.name)) continue;
      const table = change.type === 'DROP'
        ? null
        : this.serverState?.schemaTables.get(tableKey(change.database, change.name)) ?? null;
      if (change.type !== 'DROP' && table === null) continue;
      records.push(this.buildSchemaChangeRecord(metadata, change.database, sql, [{
        type: change.type,
        database: change.database,
        name: change.name,
        table,
      }]));
    }
    if (records.length > 0 && !this.batches.push(records)) {
      throw new ConnectDataError(
        'Binlog source cannot keep up; maxBufferedTransactions=' + this.options.maxBufferedTransactions + ' was reached',
      );
    }
    this.rememberBinlogPosition(event.nextPosition);
  }

  private async refreshSchemaMetadata(
    changes: readonly Extract<BinlogDdlChange, { kind: 'table' }>[],
  ): Promise<void> {
    const previous = this.serverState;
    if (previous === null) return;
    const connection = await optionalMysql2Promise.createConnection(this.options.connection);
    try {
      const [keyRows] = await connection.query<PrimaryKeyRow[]>(
        'SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME ' +
        'FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE ' +
        "WHERE CONSTRAINT_NAME = 'PRIMARY' " +
        'ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION',
      );
      const primaryKeyColumns = new Map<string, string[]>();
      for (const row of keyRows) {
        const key = tableKey(row.TABLE_SCHEMA, row.TABLE_NAME);
        const names = primaryKeyColumns.get(key) ?? [];
        names.push(row.COLUMN_NAME);
        primaryKeyColumns.set(key, names);
      }
      const primaryKeys = new Map([...primaryKeyColumns].map(([key, names]) => [key, Object.freeze(names)]));
      const schemaTables = new Map(previous.schemaTables);
      for (const change of changes) {
        if (change.previous !== undefined) {
          schemaTables.delete(tableKey(change.previous.database, change.previous.name));
        }
        const key = tableKey(change.database, change.name);
        if (change.type === 'DROP' || !isStoredSchemaHistoryTable(this.options, change.database, change.name)) {
          schemaTables.delete(key);
          continue;
        }
        const table = await readSchemaTable(
          connection,
          change.database,
          change.name,
          this.options.includeSchemaComments,
        );
        if (table === null) schemaTables.delete(key);
        else schemaTables.set(key, table);
      }
      if (!this.finished) {
        this.serverState = {
          ...previous,
          primaryKeys,
          schemaTables,
        };
      }
    } finally {
      await connection.end();
    }
  }

  private installSnapshotSchema(tables: readonly SnapshotBinlogTable[]): void {
    const previous = this.serverState;
    if (previous === null) return;
    const schemaTables = new Map<string, SchemaChangeTable>();
    const primaryKeys = new Map<string, readonly string[]>();
    for (const table of tables) {
      const key = tableKey(table.database, table.name);
      schemaTables.set(key, table.schemaTable);
      primaryKeys.set(key, table.schemaTable.primaryKeyColumnNames);
    }
    this.serverState = { ...previous, schemaTables, primaryKeys };
  }

  private async recordSnapshotSchemaHistory(snapshot: InitialSnapshotState): Promise<void> {
    const tableChanges = snapshot.historyTables.map((table) => serializeSchemaHistoryTableChange(
      'CREATE',
      table.database,
      table.name,
      table.schemaTable,
    ));
    await this.options.schemaHistoryStore.append(Object.freeze({
      source: this.schemaHistorySource(),
      position: Object.freeze({
        file: snapshot.filename,
        pos: snapshot.position,
        row: 0,
        snapshot: 'true',
      }),
      tableChanges: Object.freeze(tableChanges),
      ts_ms: Date.now(),
    }));
  }

  private schemaHistorySource(): Readonly<Record<string, unknown>> {
    return Object.freeze({
      version: '0.1.0',
      connector: this.options.flavor,
      name: this.options.topicPrefix,
      server_id: this.serverState?.serverId ?? 0,
    });
  }

  private schemaHistoryChanges(
    changes: readonly Extract<BinlogDdlChange, { kind: 'table' }>[],
  ): readonly SchemaHistoryTableChange[] {
    const output: SchemaHistoryTableChange[] = [];
    for (const change of changes) {
      const stored = isStoredSchemaHistoryTable(this.options, change.database, change.name);
      if (change.previous !== undefined &&
        isStoredSchemaHistoryTable(this.options, change.previous.database, change.previous.name) && !stored) {
        output.push(serializeSchemaHistoryTableChange(
          'DROP',
          change.previous.database,
          change.previous.name,
          null,
        ));
      }
      if (!stored) continue;
      if (change.type === 'DROP') {
        output.push(serializeSchemaHistoryTableChange('DROP', change.database, change.name, null));
        continue;
      }
      const table = this.serverState?.schemaTables.get(tableKey(change.database, change.name));
      if (table === undefined) {
        output.push(serializeSchemaHistoryTableChange('DROP', change.database, change.name, null));
        continue;
      }
      output.push(serializeSchemaHistoryTableChange(
        change.type,
        change.database,
        change.name,
        table,
        change.previous,
      ));
    }
    return Object.freeze(output);
  }

  private restoreSchemaHistory(records: readonly SchemaHistoryRecord[], offset: SourceOffset): void {
    const schemaTables = new Map<string, SchemaChangeTable>();
    for (const record of records) {
      const sourceName = record.source.name ?? record.source.server;
      if (typeof sourceName === 'string' && sourceName !== this.options.topicPrefix) continue;
      if (!binlogHistoryPositionAtOrBefore(record.position, offset)) continue;
      if (isSnapshotHistoryPosition(record.position)) schemaTables.clear();
      for (const change of record.tableChanges ?? []) {
        const id = parseSchemaHistoryTableId(change.id);
        if (change.previousId !== undefined) {
          const previous = parseSchemaHistoryTableId(change.previousId);
          schemaTables.delete(tableKey(previous.database, previous.name));
        }
        const key = tableKey(id.database, id.name);
        if (change.type === 'DROP') {
          schemaTables.delete(key);
          continue;
        }
        if (change.table === undefined) {
          schemaTables.delete(key);
          continue;
        }
        const database = change.table.database ?? id.database;
        const name = change.table.name ?? id.name;
        schemaTables.set(tableKey(database, name), schemaTableFromHistory(change.table, database, name));
      }
    }
    const primaryKeys = new Map([...schemaTables].map(([key, table]) => [key, table.primaryKeyColumnNames]));
    if (this.serverState !== null) this.serverState = { ...this.serverState, schemaTables, primaryKeys };
  }

  private buildSchemaChangeRecord(
    metadata: BinlogRecordMetadata,
    database: string,
    ddl: string | null,
    tableChanges: Parameters<SchemaChangeRecordBuilder['create']>[0]['tableChanges'],
  ): SourceRecord {
    const sourceSchema = sourceInfoSchema(this.options.flavor);
    const source = new Struct(sourceSchema)
      .put('version', '0.1.0')
      .put('connector', this.options.flavor)
      .put('name', this.options.topicPrefix)
      .put('ts_ms', BigInt(metadata.timestamp))
      .put('db', database)
      .put('server_id', BigInt(this.serverState?.serverId ?? 0))
      .put('file', metadata.filename)
      .put('pos', BigInt(metadata.position))
      .put('row', 0);
    source.put('ts_us', BigInt(metadata.timestamp) * 1_000n)
      .put('ts_ns', BigInt(metadata.timestamp) * 1_000_000n);
    if (tableChanges.length === 1) source.put('table', tableChanges[0]!.name);
    if (metadata.gtid !== null) source.put('gtid', metadata.gtid);
    if (metadata.snapshot !== undefined) source.put('snapshot', metadata.snapshot);
    if (ddl !== null) source.put('query', ddl);
    return this.schemaChangeBuilder.create({
      topicPrefix: this.options.topicNamingStrategy.schemaChangeTopic(),
      sourcePartition: this.partition,
      sourceOffset: metadata.sourceOffset,
      source,
      databaseName: database,
      schemaName: null,
      ddl,
      tableChanges,
      timestamp: metadata.timestamp,
    });
  }

  private handleWriteRows(event: BinlogEventByTypeName<'WriteRows'>): void {
    const table = this.tableFor(event.tableMap, event.tableId);
    if (this.isSignalCollection(table.database, table.name)) {
      for (let row = 0; row < event.rows.length; row++) {
        const current = event.rows[row];
        if (current === undefined) continue;
        this.appendSignalFromRow(current);
        if (this.includes(table.database, table.name)) this.appendRow(table, event, 'c', null, current, row);
      }
      return;
    }
    if (!this.includes(table.database, table.name)) return;
    for (let row = 0; row < event.rows.length; row++) {
      const current = event.rows[row];
      if (current === undefined) continue;
      this.appendRow(table, event, 'c', null, current, row);
    }
  }

  private handleUpdateRows(event: BinlogEventByTypeName<'UpdateRows'>): void {
    const table = this.tableFor(event.tableMap, event.tableId);
    if (this.isSignalCollection(table.database, table.name)) {
      for (let row = 0; row < event.rows.length; row++) {
        const current = event.rows[row];
        if (current === undefined) continue;
        if (this.includes(table.database, table.name)) {
          this.appendRow(table, event, 'u', current.before, current.after, row);
        }
      }
      return;
    }
    if (!this.includes(table.database, table.name)) return;
    for (let row = 0; row < event.rows.length; row++) {
      const current = event.rows[row];
      if (current === undefined) continue;
      this.appendRow(table, event, 'u', current.before, current.after, row);
    }
  }

  private handleDeleteRows(event: BinlogEventByTypeName<'DeleteRows'>): void {
    const table = this.tableFor(event.tableMap, event.tableId);
    if (this.isSignalCollection(table.database, table.name)) {
      if (this.options.incrementalSnapshotWatermarkingStrategy === 'insert_delete') {
        for (let row = 0; row < event.rows.length; row++) {
          const current = event.rows[row];
          if (current === undefined) continue;
          this.appendDeletedWatermark(current);
          if (this.includes(table.database, table.name)) this.appendRow(table, event, 'd', current, null, row);
        }
      } else if (this.includes(table.database, table.name)) {
        for (let row = 0; row < event.rows.length; row++) {
          const current = event.rows[row];
          if (current !== undefined) this.appendRow(table, event, 'd', current, null, row);
        }
      }
      return;
    }
    if (!this.includes(table.database, table.name)) return;
    for (let row = 0; row < event.rows.length; row++) {
      const current = event.rows[row];
      if (current === undefined) continue;
      this.appendRow(table, event, 'd', current, null, row);
    }
  }

  private appendSignalFromRow(row: Readonly<Record<string, unknown>>): void {
    const id = signalValueAsString(row.id);
    const type = signalValueAsString(row.type);
    if (id === null || type === null || id.length === 0 || type.length === 0) return;
    const data = signalValueAsString(row.data ?? row.payload) ?? '{}';
    this.transactionSignals.push(Object.freeze({ id, type, data }));
  }

  private appendDeletedWatermark(row: Readonly<Record<string, unknown>>): void {
    const id = signalValueAsString(row.id);
    if (id === null || !id.endsWith('-open')) return;
    const closeId = id.slice(0, -'-open'.length) + '-close';
    this.transactionSignals.push(Object.freeze({
      id: closeId,
      type: 'snapshot-window-close',
      data: signalValueAsString(row.data ?? row.payload) ?? '{}',
    }));
  }

  private deduplicateIncrementalWindow(
    table: BinlogTable,
    before: Readonly<Record<string, unknown>> | null,
    after: Readonly<Record<string, unknown>> | null,
  ): void {
    if (!this.incrementalContext.deduplicationNeeded ||
      this.incrementalWindowCollection !== tableKey(table.database, table.name) ||
      this.incrementalWindowKeyColumns.length === 0) return;
    for (const row of [before, after]) {
      if (row === null) continue;
      const key = this.incrementalWindowKeyColumns.map((column) => row[column]);
      if (key.some((value) => value === undefined)) continue;
      const serialized = serializeBinlogKey(key);
      this.incrementalChangedKeys.add(serialized);
      this.incrementalWindow.delete(serialized);
    }
  }

  private appendRow(
    table: BinlogTable,
    event: AnyBinlogEvent,
    operation: 'c' | 'u' | 'd',
    before: Readonly<Record<string, unknown>> | null,
    after: Readonly<Record<string, unknown>> | null,
    row: number,
  ): void {
    this.currentTransactionId ??= event.gtid ?? null;
    this.transactionStartPosition ??= Math.max(0, event.nextPosition - event.size);
    this.transactionStartTimestamp ??= event.timestamp;
    const record = this.toRecord(table, event, operation, before, after, row);
    const keyChanged = operation === 'u' && before !== null && after !== null && record.key instanceof Struct &&
      record.key.schema.fields.some(({ name }) => !isDeepStrictEqual(before[name], after[name]));
    if (keyChanged) {
      this.appendRecord(this.toRecord(table, event, 'd', before, null, row), 'd');
      this.appendRecord(this.toRecord(table, event, 'c', null, after, row), 'c');
    } else {
      this.appendRecord(record, operation);
    }
    this.deduplicateIncrementalWindow(table, before, after);
    if (this.transactionRecords.length > this.options.maxTransactionEvents) {
      throw new ConnectDataError(
        'Binlog transaction exceeds maxTransactionEvents=' + this.options.maxTransactionEvents,
      );
    }
  }

  private appendRecord(record: SourceRecord, operation: 'c' | 'u' | 'd'): void {
    this.transactionRecords.push(record);
    if (operation === 'd' && this.options.tombstonesOnDelete) {
      this.transactionRecords.push(new SourceRecord({
        sourcePartition: record.sourcePartition,
        sourceOffset: record.sourceOffset,
        topic: record.topic,
        kafkaPartition: record.kafkaPartition,
        keySchema: record.keySchema,
        key: record.key,
        valueSchema: null,
        value: null,
        timestamp: record.timestamp,
        headers: record.headers,
      }));
    }
  }

  private toRecord(
    table: BinlogTable,
    event: AnyBinlogEvent,
    operation: 'c' | 'u' | 'd',
    beforeRow: Readonly<Record<string, unknown>> | null,
    afterRow: Readonly<Record<string, unknown>> | null,
    row: number,
  ): SourceRecord {
    const filename = this.currentFilename;
    if (filename === null) throw new ConnectDataError('Binlog filename is not available for source metadata');
    return this.buildRecord(table, operation, beforeRow, afterRow, row, {
      filename,
      position: event.nextPosition,
      timestamp: event.timestamp,
      gtid: event.gtid ?? this.currentTransactionId,
      sourceOffset: Object.freeze({
        file: filename,
        pos: event.nextPosition,
        row,
        ...(event.gtid === undefined ? {} : { gtid: event.gtid }),
      }),
    });
  }

  private toSnapshotRecord(
    table: BinlogTable,
    row: Readonly<Record<string, unknown>>,
    snapshot: BinlogCoordinates,
    snapshotMarker: 'true' | 'last',
  ): SourceRecord {
    const sourceOffset: SourceOffset = Object.freeze({
      file: snapshot.filename,
      pos: snapshot.position,
      row: 0,
      snapshot: snapshotMarker,
    });
    return this.buildRecord(table, 'r', null, row, 0, {
      ...snapshot,
      timestamp: Date.now(),
      gtid: null,
      snapshot: snapshotMarker,
      sourceOffset,
    });
  }

  private buildRecord(
    table: BinlogTable,
    operation: 'r' | 'c' | 'u' | 'd',
    beforeRow: Readonly<Record<string, unknown>> | null,
    afterRow: Readonly<Record<string, unknown>> | null,
    row: number,
    metadata: BinlogRecordMetadata,
  ): SourceRecord {
    const collection = dataCollectionId({
      identifier: `${table.database}.${table.name}`,
      catalog: table.database,
      table: table.name,
    });
    const topic = this.options.topicNamingStrategy.dataChangeTopic(collection);
    const columns = table.columns;
    const rowSchema = Schema.struct(columns.map((column): SchemaFieldDefinition => ({
      name: column.COLUMN_NAME,
      schema: this.fieldSchema(table, column),
    })), { name: topic + '.Value' }).withOptional();
    const configuredKeyColumns = resolveMessageKeyColumns(
      this.options.messageKeyColumns,
      this.options.topicPrefix,
      table.database,
      table.name,
      columns.map((column) => column.COLUMN_NAME),
    );
    const keyColumns = configuredKeyColumns ??
      this.binlogPrimaryKeys.get(tableKey(table.database, table.name)) ??
      this.serverState?.primaryKeys.get(tableKey(table.database, table.name)) ?? [];
    const keySchema = keyColumns.length === 0
      ? null
      : Schema.struct(keyColumns.map((name): SchemaFieldDefinition => {
        const column = columns.find((entry) => entry.COLUMN_NAME === name);
        if (column === undefined) {
          throw new ConnectDataError('Binlog table metadata is missing primary key column ' + name);
        }
        return { name, schema: this.fieldSchema(table, column) };
      }), { name: topic + '.Key' });
    const keyRow = afterRow ?? beforeRow;
    const key = keySchema === null || keyRow === null
      ? null
      : mapRow(
        keySchema,
        keyRow,
        keyColumns.map((name) => columns.find((column) => column.COLUMN_NAME === name)!),
        table,
        this.customConverters,
        this.columnMappers,
      );
    const before = beforeRow === null ? null : mapRow(rowSchema, beforeRow, columns, table, this.customConverters, this.columnMappers);
    const after = afterRow === null ? null : mapRow(rowSchema, afterRow, columns, table, this.customConverters, this.columnMappers);
    const sourceSchema = sourceInfoSchema(this.options.flavor);
    const source = new Struct(sourceSchema)
      .put('version', '0.1.0')
      .put('connector', this.options.flavor)
      .put('name', this.options.topicPrefix)
      .put('ts_ms', BigInt(metadata.timestamp))
      .put('ts_us', BigInt(metadata.timestamp) * 1_000n)
      .put('ts_ns', BigInt(metadata.timestamp) * 1_000_000n)
      .put('db', table.database)
      .put('table', table.name)
      .put('server_id', BigInt(this.serverState?.serverId ?? 0))
      .put('file', metadata.filename)
      .put('pos', BigInt(metadata.position))
      .put('row', row)
      .put('gtid', metadata.gtid);
    if (metadata.snapshot !== undefined) source.put('snapshot', metadata.snapshot);
    const envelope = Envelope.defineSchema()
      .withRecord(rowSchema)
      .withSource(sourceSchema)
      .withName(topic + '.Envelope')
      .build();
    const eventTimestamp = Number.isSafeInteger(metadata.timestamp) ? metadata.timestamp : null;
    const value = operation === 'r'
      ? envelope.read(after, source, eventTimestamp)
      : operation === 'c'
        ? envelope.create(after, source, eventTimestamp)
        : operation === 'u'
          ? envelope.update(before, after, source, eventTimestamp)
          : envelope.delete(before, source, eventTimestamp);
    return augmentSourceRecordKey(new SourceRecord({
      sourcePartition: this.partition,
      sourceOffset: metadata.sourceOffset,
      topic,
      keySchema,
      key,
      valueSchema: envelope.schema,
      value,
      timestamp: eventTimestamp,
    }), this.options.topicNamingStrategy, collection);
  }

  private fieldSchema(table: BinlogTable, column: ColumnSchema): Schema {
    const metadata = binlogColumnMetadata(table, column);
    return buildRelationalFieldSchema(metadata, columnSchema(column, metadata.optional), this.customConverters, this.columnMappers);
  }

  private tableFor(tableMap: Record<number, TableMapEntry>, tableId: number): BinlogTable {
    const table = tableMap[tableId];
    if (table === undefined) throw new ConnectDataError('Binlog row event has no matching table metadata');
    if (!Array.isArray(table.columnSchemas) || table.columnSchemas.length === 0) {
      throw new ConnectDataError(
        'Binlog table metadata is unavailable; set binlog_row_metadata=FULL or grant INFORMATION_SCHEMA access',
      );
    }
    const database = table.parentSchema;
    const name = table.tableName;
    const schemaTable = this.serverState?.schemaTables.get(tableKey(database, name));
    return {
      database,
      name,
      columns: table.columnSchemas,
      ...(table.columns === undefined ? {} : { nativeTypes: Object.freeze(table.columns.map((column) => column.type)) }),
      ...(schemaTable === undefined ? {} : { schemaTable }),
    };
  }

  private includes(database: string, table: string): boolean {
    return isIncludedTable(this.options, database, table);
  }

  private includesDatabase(database: string): boolean {
    if (SYSTEM_DATABASES.has(database.toLowerCase())) return false;
    if (this.options.databaseInclude !== null && !matchesAny(this.options.databaseInclude, database)) return false;
    return this.options.databaseExclude === null || !matchesAny(this.options.databaseExclude, database);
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
        throw new ConnectDataError('MySQL and MariaDB signal snapshots support type=INCREMENTAL');
      }
      if (this.options.signalDataCollections.length === 0) {
        throw new ConnectDataError('MySQL and MariaDB incremental snapshots require signal.data.collection');
      }
      const collections = await this.expandSnapshotCollections(parsed.dataCollections);
      if (collections.length === 0) {
        throw new ConnectDataError('The incremental snapshot signal did not match any captured tables');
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
      if (!this.taskSignal?.aborted) this.fail(asError(error));
    }).finally(() => {
      if (this.incrementalSnapshotRun === tracked) this.incrementalSnapshotRun = null;
      if (!this.taskSignal?.aborted && this.incrementalContext.snapshotRunning &&
        !this.incrementalContext.snapshotPaused) this.startPendingIncrementalSnapshot();
    });
    this.incrementalSnapshotRun = tracked;
  }

  private async runIncrementalSnapshot(): Promise<void> {
    const signal = this.taskSignal!;
    const connection = await optionalMysql2Promise.createConnection(this.options.connection);
    this.incrementalSnapshotConnection = connection;
    try {
      if (signal.aborted || this.finished) return;
      await connection.query("SET SESSION time_zone = '+00:00'");
      const tables = await readCapturedTables(connection, this.options, signal, false);
      const tableById = new Map(tables.map((table) => [tableKey(table.database, table.name), table]));
      while (!signal.aborted && !this.finished && this.incrementalContext.snapshotRunning) {
        this.applySnapshotStopRequests();
        while (this.incrementalContext.snapshotPaused && !signal.aborted && !this.finished &&
          this.incrementalContext.snapshotRunning) {
          await delay(100, signal);
          this.applySnapshotStopRequests();
        }
        if (signal.aborted || this.finished) return;
        const current = this.incrementalContext.currentDataCollection;
        if (current === null) break;
        const collection = parseBinlogTableIdentifier(current.identifier);
        const table = tableById.get(tableKey(collection.database, collection.table));
        if (table === undefined) {
          throw new ConnectDataError(`Incremental snapshot table '${current.identifier}' is not available`);
        }
        const configuredKeyColumns = resolveMessageKeyColumns(
          this.options.messageKeyColumns,
          this.options.topicPrefix,
          table.database,
          table.name,
          table.columns.map((column) => column.COLUMN_NAME),
        );
        const primaryKeyColumns = configuredKeyColumns ??
          this.serverState?.primaryKeys.get(tableKey(table.database, table.name));
        const keyColumns = resolveIncrementalKeyColumns(table, current.surrogateKey, primaryKeyColumns);
        this.incrementalWindowCollection = tableKey(table.database, table.name);
        this.incrementalWindowTable = table;
        this.incrementalWindowKeyColumns = keyColumns;
        this.incrementalWindow.clear();
        this.incrementalChangedKeys.clear();

        const chunkId = this.incrementalContext.startNewChunk();
        await this.emitSnapshotWatermark(chunkId + '-open', 'snapshot-window-open', signal, connection);
        if (signal.aborted || this.finished) return;
        let maximumKey = this.incrementalContext.maximumKey;
        if (maximumKey === null) {
          maximumKey = await this.readMaximumKey(connection, table, keyColumns, current.additionalCondition, signal);
          if (maximumKey === null) {
            await this.emitSnapshotWatermark(chunkId + '-close', 'snapshot-window-close', signal, connection);
            this.completeCurrentSnapshotCollection();
            continue;
          }
          this.incrementalContext.setMaximumKey(maximumKey);
          this.incrementalContext.setTotalRows(await this.countSnapshotRows(
            connection,
            table,
            keyColumns,
            current.additionalCondition,
            maximumKey,
          ));
        }

        const rows = await this.readSnapshotChunk(
          connection,
          table,
          keyColumns,
          current.additionalCondition,
          this.incrementalContext.chunkEnd,
          maximumKey,
          signal,
        );
        for (const row of rows) {
          const key = keyColumns.map((column) => row[column]);
          if (key.some((value) => value === undefined)) {
            throw new ConnectDataError(`Incremental snapshot row from '${current.identifier}' is missing a key value`);
          }
          const serializedKey = serializeBinlogKey(key);
          if (!this.incrementalChangedKeys.has(serializedKey)) this.incrementalWindow.set(serializedKey, row);
        }
        const lastRow = rows.at(-1);
        if (lastRow !== undefined) {
          this.incrementalContext.nextChunkPosition(keyColumns.map((column) => lastRow[column]));
        }
        await this.emitSnapshotWatermark(chunkId + '-close', 'snapshot-window-close', signal, connection);
        if (signal.aborted || this.finished) return;
        if (rows.length < this.options.incrementalSnapshotChunkSize ||
          (lastRow !== undefined && serializeBinlogKey(keyColumns.map((column) => lastRow[column])) ===
            serializeBinlogKey(maximumKey))) {
          this.completeCurrentSnapshotCollection();
        }
      }
      if (!this.incrementalContext.snapshotRunning) this.incrementalContext.unsetCorrelationId();
    } finally {
      if (this.incrementalSnapshotConnection === connection) this.incrementalSnapshotConnection = null;
      await connection.end().catch(() => undefined);
    }
  }

  private async readMaximumKey(
    connection: Awaited<ReturnType<typeof createConnection>>,
    table: SnapshotBinlogTable,
    keyColumns: readonly string[],
    additionalCondition: string,
    signal: AbortSignal,
  ): Promise<readonly unknown[] | null> {
    if (signal.aborted) throw signal.reason;
    const order = keyColumns.map((column) => `${quoteIdentifier(column)} DESC`).join(', ');
    const where = additionalCondition.trim().length === 0 ? '' : ` WHERE (${additionalCondition})`;
    const sql = `SELECT ${keyColumns.map(quoteIdentifier).join(', ')} FROM ` +
      `${quoteIdentifier(table.database)}.${quoteIdentifier(table.name)}${where} ORDER BY ${order} LIMIT 1`;
    const [rows] = await connection.query<RowDataPacket[]>(sql);
    const row = rows[0];
    return row === undefined ? null : Object.freeze(keyColumns.map((column) => row[column]));
  }

  private async countSnapshotRows(
    connection: Awaited<ReturnType<typeof createConnection>>,
    table: SnapshotBinlogTable,
    keyColumns: readonly string[],
    additionalCondition: string,
    maximumKey: readonly unknown[],
  ): Promise<number | null> {
    try {
      const predicate = buildBinlogChunkPredicate(keyColumns, null, maximumKey, additionalCondition);
      const [rows] = await connection.query<RowDataPacket[]>(
        `SELECT COUNT(*) AS total FROM ${quoteIdentifier(table.database)}.${quoteIdentifier(table.name)} WHERE ${predicate.sql}`,
        predicate.values as never,
      );
      const total = Number(rows[0]?.total);
      return Number.isSafeInteger(total) && total >= 0 ? total : null;
    } catch {
      return null;
    }
  }

  private async readSnapshotChunk(
    connection: Awaited<ReturnType<typeof createConnection>>,
    table: SnapshotBinlogTable,
    keyColumns: readonly string[],
    additionalCondition: string,
    startKey: readonly unknown[] | null,
    maximumKey: readonly unknown[],
    signal: AbortSignal,
  ): Promise<readonly Readonly<Record<string, unknown>>[]> {
    if (signal.aborted) throw signal.reason;
    const predicate = buildBinlogChunkPredicate(keyColumns, startKey, maximumKey, additionalCondition);
    const sql = `SELECT * FROM ${quoteIdentifier(table.database)}.${quoteIdentifier(table.name)} ` +
      `WHERE ${predicate.sql} ORDER BY ${keyColumns.map(quoteIdentifier).join(', ')} LIMIT ?`;
    const [rows] = await connection.query<RowDataPacket[]>(sql, [
      ...predicate.values,
      this.options.incrementalSnapshotChunkSize,
    ] as never);
    return Object.freeze(rows.map((row) => row as Readonly<Record<string, unknown>>));
  }

  private async emitSnapshotWatermark(
    id: string,
    type: 'snapshot-window-open' | 'snapshot-window-close',
    signal: AbortSignal,
    connection: Awaited<ReturnType<typeof createConnection>>,
  ): Promise<void> {
    if (signal.aborted) return;
    const snapshotDatabase = this.incrementalWindowCollection === null
      ? null
      : parseBinlogTableIdentifier(this.incrementalWindowCollection).database;
    const target = this.options.signalDataCollections.length === 1
      ? this.options.signalDataCollections[0]
      : this.options.signalDataCollections.find((candidate) => candidate.database === snapshotDatabase);
    if (target === undefined) throw new ConnectDataError('MySQL and MariaDB incremental snapshots require signal.data.collection');
    const table = `${quoteIdentifier(target.database)}.${quoteIdentifier(target.table)}`;
    const waitForEvent = this.waitForWatermark(id, signal);
    try {
      if (type === 'snapshot-window-close' && this.options.incrementalSnapshotWatermarkingStrategy === 'insert_delete') {
        const openId = id.slice(0, -'-close'.length) + '-open';
        await connection.query(`DELETE FROM ${table} WHERE ${quoteIdentifier('id')} = ?`, [openId]);
      } else {
        const data = this.snapshotWatermarkData(type);
        await connection.query(
          `INSERT INTO ${table} (${quoteIdentifier('id')}, ${quoteIdentifier('type')}, ${quoteIdentifier('data')}) VALUES (?, ?, ?)`,
          [id, type, data],
        );
      }
      await waitForEvent;
    } catch (error) {
      this.watermarkWaiters.get(id)?.();
      throw error;
    }
  }

  private snapshotWatermarkData(
    type: 'snapshot-window-open' | 'snapshot-window-close',
  ): string {
    if (type === 'snapshot-window-open') {
      const current = this.incrementalContext.currentDataCollection;
      const openedAt = new Date().toISOString();
      const metadata: Record<string, string> = { openWindowTimestamp: openedAt };
      if (current?.correlationId !== null && current?.correlationId !== undefined) {
        metadata.correlationId = current.correlationId;
      }
      if (current !== null) metadata.dataCollectionId = current.identifier;
      this.incrementalWindowSignalMetadata = Object.freeze(metadata);
      return JSON.stringify(metadata);
    }
    const openMetadata = this.incrementalWindowSignalMetadata ?? {};
    const metadata: Record<string, string> = {};
    if (openMetadata.openWindowTimestamp !== undefined) metadata.openWindowTimestamp = openMetadata.openWindowTimestamp;
    metadata.closeWindowTimestamp = new Date().toISOString();
    if (openMetadata.correlationId !== undefined) metadata.correlationId = openMetadata.correlationId;
    if (openMetadata.dataCollectionId !== undefined) metadata.dataCollectionId = openMetadata.dataCollectionId;
    return JSON.stringify(metadata);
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
      this.incrementalContext.openWindow(id);
      this.watermarkWaiters.get(id)?.();
      return;
    }
    if (!this.incrementalContext.closeWindow(id)) {
      this.watermarkWaiters.get(id)?.();
      return;
    }
    const table = this.incrementalWindowTable;
    const baseOffset = sourceOffset ?? this.lastCommittedOffset;
    if (table !== null && baseOffset !== null) {
      let batch: SourceRecord[] = [];
      let row = 0;
      for (const snapshotRow of this.incrementalWindow.values()) {
        const key = this.incrementalWindowKeyColumns.map((column) => snapshotRow[column]);
        this.incrementalContext.sendEvent(key);
        const recordOffset = this.incrementalContext.snapshotRunning
          ? this.incrementalContext.store({ ...baseOffset, snapshot: 'incremental', row }) as SourceOffset
          : Object.freeze({ ...baseOffset, snapshot: 'incremental', row });
        batch.push(this.buildRecord(table, 'r', null, snapshotRow, row, {
          filename: String(baseOffset.file ?? ''),
          position: Number(baseOffset.pos ?? 0),
          timestamp: Date.now(),
          gtid: typeof baseOffset.gtid === 'string' ? baseOffset.gtid : null,
          snapshot: 'incremental',
          sourceOffset: recordOffset,
        }));
        row++;
        if (batch.length >= this.options.snapshotFetchSize) {
          await this.pushIncrementalSnapshotBatch(batch);
          batch = [];
        }
      }
      if (batch.length > 0) await this.pushIncrementalSnapshotBatch(batch);
    }
    this.incrementalWindow.clear();
    this.incrementalChangedKeys.clear();
    this.incrementalWindowCollection = null;
    this.incrementalWindowTable = null;
    this.incrementalWindowKeyColumns = Object.freeze([]);
    this.incrementalWindowSignalMetadata = null;
    this.watermarkWaiters.get(id)?.();
  }

  private async pushIncrementalSnapshotBatch(records: readonly SourceRecord[]): Promise<void> {
    const pushed = await this.batches.pushAsync(records, this.taskSignal!);
    if (!pushed && !this.taskSignal?.aborted) {
      throw new ConnectDataError('MySQL incremental snapshot queue closed before all records were delivered');
    }
  }

  private async expandSnapshotCollections(patterns: readonly string[]): Promise<readonly string[]> {
    const connection = await optionalMysql2Promise.createConnection(this.options.connection);
    try {
      const tables = await readCapturedTables(connection, this.options, this.taskSignal ?? undefined, false);
      const available = tables.filter((table) => !this.isSignalCollection(table.database, table.name));
      const matched = new Set<string>();
      for (const pattern of patterns) {
        let compiled: RegExp;
        try {
          compiled = new RegExp(`^(?:${pattern})$`, 'i');
        } catch (error) {
          throw new ConnectDataError(`Invalid incremental snapshot data-collection pattern '${pattern}'`, { cause: error });
        }
        for (const table of available) {
          const identifier = table.database + '.' + table.name;
          if (compiled.test(identifier)) matched.add(identifier);
        }
      }
      return Object.freeze([...matched]);
    } finally {
      await connection.end().catch(() => undefined);
    }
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

  private isSignalCollection(database: string, table: string): boolean {
    return this.options.signalDataCollections.some((signalTable) =>
      signalTable.database === database && signalTable.table === table);
  }

  private async completeTransaction(event: AnyBinlogEvent, gtids: string | undefined): Promise<void> {
    const pendingSignals = this.transactionSignals;
    const pendingRecords = this.transactionRecords;
    const transactionId = this.currentTransactionId;
    const transactionStartPosition = this.transactionStartPosition;
    const transactionStartTimestamp = this.transactionStartTimestamp;
    const hasTransactionMetadata = this.options.provideTransactionMetadata &&
      (transactionId !== null || transactionStartPosition !== null || transactionStartTimestamp !== null);
    if (pendingRecords.length === 0 && !hasTransactionMetadata && pendingSignals.length === 0) {
      this.resetTransaction();
      this.rememberBinlogPosition(event.nextPosition);
      return;
    }
    const filename = this.currentFilename;
    if (filename === null) throw new ConnectDataError('Binlog filename is not available for offset tracking');
    const baseOffset: SourceOffset = Object.freeze({
      file: filename,
      pos: event.nextPosition,
      ...(this.currentTransactionId === null ? {} : { gtid: this.currentTransactionId }),
      ...(gtids === undefined ? {} : { gtids }),
    });
    this.lastCommittedOffset = baseOffset;
    this.resetTransaction();
    for (const signal of pendingSignals) {
      await this.serializeSignalOperation(() => this.processSignal(signal, undefined, baseOffset));
    }
    const offset = this.incrementalContext.snapshotRunning
      ? this.incrementalContext.store(baseOffset) as SourceOffset
      : baseOffset;
    const records = pendingRecords.map((record) => new SourceRecord({
      sourcePartition: record.sourcePartition,
      sourceOffset: offset,
      topic: record.topic,
      kafkaPartition: record.kafkaPartition,
      keySchema: record.keySchema,
      key: record.key,
      valueSchema: record.valueSchema,
      value: record.value,
      timestamp: record.timestamp,
      headers: record.headers,
    }));
    if (event.nextPosition > 0) {
      for (const record of records) {
        if (!(record.value instanceof Struct)) continue;
        const source = record.value.get<unknown>('source');
        if (source instanceof Struct && source.get<unknown>('pos') === 0n) {
          source.put('pos', BigInt(event.nextPosition));
        }
      }
    }
    if (this.options.provideTransactionMetadata && (records.length > 0 || hasTransactionMetadata)) {
      const dataRecords = records.filter((record) =>
        record.value instanceof Struct && Envelope.isEnvelopeSchema(record.valueSchema));
      const perDataCollectionEventCount = new Map<string, number>();
      for (const record of dataRecords) {
        const collection = record.topic ?? '';
        perDataCollectionEventCount.set(collection, (perDataCollectionEventCount.get(collection) ?? 0) + 1);
      }
      const transactionKey = transactionId ??
        `file=${filename},pos=${transactionStartPosition ?? dataRecords[0]?.sourceOffset.pos ?? event.nextPosition}`;
      const context: TransactionContext = Object.freeze({
        transactionId: transactionKey,
        totalEventCount: dataRecords.length,
        perDataCollectionEventCount,
      });
      const beginTimestamp = transactionStartTimestamp ?? dataRecords[0]?.timestamp ?? event.timestamp;
      records.unshift(this.transactionBoundary('BEGIN', context, beginTimestamp, offset));
      const collectionOrder = new Map<string, number>();
      let totalOrder = 0;
      for (const record of dataRecords) {
        const collection = record.topic ?? '';
        const dataCollectionOrder = (collectionOrder.get(collection) ?? 0) + 1;
        collectionOrder.set(collection, dataCollectionOrder);
        totalOrder++;
        (record.value as Struct).put('transaction', this.transactionStructMaker.buildTransactionBlock(
          { ...context, totalEventCount: totalOrder },
          dataCollectionOrder,
        ));
      }
      records.push(this.transactionBoundary('END', context, event.timestamp, offset));
    }
    if (records.length > 0 && !this.batches.push(records)) {
      throw new ConnectDataError(
        'Binlog source cannot keep up; maxBufferedTransactions=' + this.options.maxBufferedTransactions + ' was reached',
      );
    }
    this.rememberBinlogPosition(event.nextPosition);
  }

  private rememberBinlogPosition(position: number): void {
    if (this.currentFilename !== null && Number.isSafeInteger(position) && position >= 4) {
      this.binlogResumeOptions = { filename: this.currentFilename, position };
    }
  }

  private transactionBoundary(
    status: 'BEGIN' | 'END',
    context: TransactionContext,
    timestamp: number,
    sourceOffset: SourceOffset,
  ): SourceRecord {
    const schemas = this.transactionStructMaker.schemas;
    return new SourceRecord({
      sourcePartition: this.partition,
      sourceOffset,
      topic: this.options.topicNamingStrategy.transactionTopic(),
      keySchema: schemas.key,
      key: this.transactionStructMaker.buildTransactionKey(context.transactionId),
      valueSchema: schemas.value,
      value: status === 'BEGIN'
        ? this.transactionStructMaker.buildBeginTransactionValue(context, timestamp)
        : this.transactionStructMaker.buildEndTransactionValue(context, timestamp),
      timestamp,
    });
  }

  private resetTransaction(): void {
    this.transactionRecords = [];
    this.transactionSignals = [];
    this.currentTransactionId = null;
    this.transactionStartPosition = null;
    this.transactionStartTimestamp = null;
  }

  private fail(error: Error): void {
    if (this.finished) return;
    this.finished = true;
    this.shutdown.abort(error);
    this.closeIncrementalSnapshotConnection();
    this.batches.fail(error);
    this.snapshotBatches.fail(error);
    this.context?.raiseError(error);
    this.client?.stop();
  }

  private finish(): void {
    if (this.finished) return;
    this.finished = true;
    this.closeIncrementalSnapshotConnection();
    this.batches.finish();
    this.snapshotBatches.finish();
  }

  private closeIncrementalSnapshotConnection(): void {
    const connection = this.incrementalSnapshotConnection;
    this.incrementalSnapshotConnection = null;
    if (connection !== null) connection.destroy();
    for (const complete of this.watermarkWaiters.values()) complete();
    this.watermarkWaiters.clear();
  }
}

interface BinlogTable {
  readonly database: string;
  readonly name: string;
  readonly columns: readonly ColumnSchema[];
  readonly nativeTypes?: readonly number[];
  readonly schemaTable?: SchemaChangeTable;
}

function resolveMessageKeyColumns(
  mappings: readonly MessageKeyColumnMapping[],
  topicPrefix: string,
  database: string,
  table: string,
  columnNames: readonly string[],
): readonly string[] | undefined {
  const tableNames = [database + '.' + table, topicPrefix + '.' + database + '.' + table];
  const selected = new Set<string>();
  for (const mapping of mappings) {
    if (!tableNames.some((tableName) => mapping.tablePattern.test(tableName))) continue;
    for (const name of columnNames) {
      if (mapping.columnNames.includes(name)) selected.add(name);
    }
  }
  return selected.size === 0 ? undefined : Object.freeze([...selected]);
}

function parseMessageKeyColumns(value: string | undefined): readonly MessageKeyColumnMapping[] {
  if (value === undefined) return Object.freeze([]);
  if (value.trim().length === 0) throw new ConnectDataError('message.key.columns must not be empty');
  return Object.freeze(value.split(';').map((entry) => {
    const match = /^\s*([^:]+):([^:,]+(?:,[^:,]+)*)\s*$/.exec(entry);
    if (match === null) {
      throw new ConnectDataError(
        'message.key.columns entry ' + entry + ' must use <table-pattern>:<column>[,<column>...] form',
      );
    }
    let tablePattern: RegExp;
    const tablePatternText = match[1]!.trim();
    if (tablePatternText.length === 0) {
      throw new ConnectDataError('message.key.columns table patterns must not be empty');
    }
    try {
      tablePattern = new RegExp('^(?:' + tablePatternText + ')$');
    } catch (error) {
      throw new ConnectDataError('message.key.columns contains an invalid table pattern', { cause: error });
    }
    const columnNames = match[2]!.split(',').map((name) => name.trim());
    if (columnNames.some((name) => name.length === 0)) {
      throw new ConnectDataError('message.key.columns column names must not be empty');
    }
    return Object.freeze({ tablePattern, columnNames: Object.freeze(columnNames) });
  }));
}

interface SnapshotBinlogTable extends BinlogTable {
  readonly schemaTable: SchemaChangeTable;
  readonly ddl?: string;
}

class RecordBatchQueue {
  private readonly queue: (readonly SourceRecord[])[] = [];
  private readonly waiters = new Set<() => void>();
  private readonly spaceWaiters = new Set<() => void>();
  private closed = false;
  private failure: Error | null = null;

  constructor(private readonly maxSize: number) {}

  push(batch: readonly SourceRecord[]): boolean {
    if (this.closed || this.failure !== null || this.queue.length >= this.maxSize) return false;
    this.queue.push(Object.freeze([...batch]));
    this.notify();
    return true;
  }

  async pushAsync(batch: readonly SourceRecord[], signal: AbortSignal): Promise<boolean> {
    while (true) {
      if (signal.aborted || this.closed || this.failure !== null) return false;
      if (this.queue.length < this.maxSize) {
        this.queue.push(Object.freeze([...batch]));
        this.notify();
        return true;
      }
      await new Promise<void>((resolve) => {
        const wake = () => {
          signal.removeEventListener('abort', wake);
          this.spaceWaiters.delete(wake);
          resolve();
        };
        this.spaceWaiters.add(wake);
        signal.addEventListener('abort', wake, { once: true });
      });
    }
  }

  async take(signal: AbortSignal): Promise<readonly SourceRecord[] | null> {
    while (true) {
      if (signal.aborted) return null;
      if (this.failure !== null) throw this.failure;
      const batch = this.queue.shift();
      if (batch !== undefined) {
        this.notify();
        return batch;
      }
      if (this.closed) return null;
      await new Promise<void>((resolve) => {
        const wake = () => {
          signal.removeEventListener('abort', wake);
          this.waiters.delete(wake);
          resolve();
        };
        this.waiters.add(wake);
        signal.addEventListener('abort', wake, { once: true });
      });
    }
  }

  finish(): void {
    this.closed = true;
    this.notify();
  }

  fail(error: Error): void {
    this.failure = error;
    this.notify();
  }

  private notify(): void {
    for (const waiter of this.waiters) waiter();
    for (const waiter of this.spaceWaiters) waiter();
  }
}

function normalizeOptions(
  flavor: BinlogConnectorFlavor,
  options: BinlogSourceConnectorOptions,
): NormalizedBinlogOptions {
  if (typeof options !== 'object' || options === null || Array.isArray(options)) {
    throw new ConnectDataError('Binlog connector options must be an object');
  }
  if (typeof options.connection !== 'object' || options.connection === null) {
    throw new ConnectDataError('Binlog connection options are required');
  }
  if (!Number.isSafeInteger(options.serverId) || options.serverId < 1 || options.serverId > 4_294_967_295) {
    throw new ConnectDataError('serverId must be an integer between 1 and 4294967295');
  }
  if (typeof options.topicPrefix !== 'string' || options.topicPrefix.trim().length === 0) {
    throw new ConnectDataError('topicPrefix must be a non-empty string');
  }
  const binlogMetadataBasedSchema = options.binlogMetadataBasedSchema ?? false;
  if (typeof binlogMetadataBasedSchema !== 'boolean') {
    throw new ConnectDataError('binlogMetadataBasedSchema must be a boolean');
  }
  if (options.messageKeyColumns !== undefined && typeof options.messageKeyColumns !== 'string') {
    throw new ConnectDataError('messageKeyColumns must be a string');
  }
  if (options.databaseIncludeList !== undefined && options.databaseExcludeList !== undefined) {
    throw new ConnectDataError('databaseIncludeList and databaseExcludeList are mutually exclusive');
  }
  if (options.tableIncludeList !== undefined && options.tableExcludeList !== undefined) {
    throw new ConnectDataError('tableIncludeList and tableExcludeList are mutually exclusive');
  }
  const snapshotMode = options.snapshotMode ?? 'initial';
  if (!['initial', 'initial_only', 'always', 'no_data', 'never', 'when_needed', 'recovery', 'configuration_based', 'custom'].includes(snapshotMode)) {
    throw new ConnectDataError(
      "snapshotMode must be 'initial', 'initial_only', 'always', 'no_data', 'never', 'when_needed', 'recovery', 'configuration_based', or 'custom'",
    );
  }
  const snapshotFetchSize = options.snapshotFetchSize ?? 1_000;
  if (!Number.isSafeInteger(snapshotFetchSize) || snapshotFetchSize < 1) {
    throw new ConnectDataError('snapshotFetchSize must be a positive safe integer');
  }
  const incrementalSnapshotChunkSize = options.incrementalSnapshotChunkSize ?? 1_024;
  if (!Number.isSafeInteger(incrementalSnapshotChunkSize) || incrementalSnapshotChunkSize < 1) {
    throw new ConnectDataError('incrementalSnapshotChunkSize must be a positive safe integer');
  }
  const incrementalSnapshotWatermarkingStrategy = options.incrementalSnapshotWatermarkingStrategy ?? 'insert_insert';
  if (incrementalSnapshotWatermarkingStrategy !== 'insert_insert' &&
    incrementalSnapshotWatermarkingStrategy !== 'insert_delete') {
    throw new ConnectDataError('incrementalSnapshotWatermarkingStrategy must be insert_insert or insert_delete');
  }
  const maxTransactionEvents = options.maxTransactionEvents ?? 100_000;
  if (options.reconnect !== undefined &&
    (typeof options.reconnect !== 'object' || options.reconnect === null || Array.isArray(options.reconnect))) {
    throw new ConnectDataError('reconnect must be an object');
  }
  const reconnect = {
    initialDelayMs: options.reconnect?.initialDelayMs ?? 1000,
    maxDelayMs: options.reconnect?.maxDelayMs ?? 30_000,
    maxRetries: options.reconnect?.maxRetries ?? Number.POSITIVE_INFINITY,
  };
  if (!Number.isSafeInteger(reconnect.initialDelayMs) || reconnect.initialDelayMs < 0 ||
    !Number.isSafeInteger(reconnect.maxDelayMs) || reconnect.maxDelayMs < reconnect.initialDelayMs ||
    reconnect.maxDelayMs > 2_147_483_647 ||
    !(Number.isSafeInteger(reconnect.maxRetries) || reconnect.maxRetries === Number.POSITIVE_INFINITY) ||
    reconnect.maxRetries < 0) {
    throw new ConnectDataError('reconnect requires valid delays and a non-negative maxRetries');
  }
  const provideTransactionMetadata = options.provideTransactionMetadata ?? false;
  const includeSchemaChanges = options.includeSchemaChanges ?? true;
  const includeSchemaComments = options.includeSchemaComments ?? false;
  const maxBufferedTransactions = options.maxBufferedTransactions ?? 256;
  if (typeof provideTransactionMetadata !== 'boolean') {
    throw new ConnectDataError('provideTransactionMetadata must be a boolean');
  }
  if (typeof includeSchemaChanges !== 'boolean') {
    throw new ConnectDataError('includeSchemaChanges must be a boolean');
  }
  if (typeof includeSchemaComments !== 'boolean') {
    throw new ConnectDataError('includeSchemaComments must be a boolean');
  }
  if (options.ignoreGtidOnRecovery !== undefined && typeof options.ignoreGtidOnRecovery !== 'boolean') {
    throw new ConnectDataError('ignoreGtidOnRecovery must be a boolean');
  }
  if (!Number.isSafeInteger(maxTransactionEvents) || maxTransactionEvents < 1) {
    throw new ConnectDataError('maxTransactionEvents must be a positive safe integer');
  }
  if (!Number.isSafeInteger(maxBufferedTransactions) || maxBufferedTransactions < 1) {
    throw new ConnectDataError('maxBufferedTransactions must be a positive safe integer');
  }
  if (options.schemaHistoryStore !== undefined && options.schemaHistoryFilePath !== undefined) {
    throw new ConnectDataError('Configure schemaHistoryStore or schemaHistoryFilePath, not both');
  }
  if (options.schemaHistoryFilePath !== undefined &&
    (typeof options.schemaHistoryFilePath !== 'string' || options.schemaHistoryFilePath.trim().length === 0)) {
    throw new ConnectDataError('schemaHistoryFilePath must be a non-empty string');
  }
  if (options.schemaHistoryStoreOnlyCapturedTablesDdl !== undefined &&
    typeof options.schemaHistoryStoreOnlyCapturedTablesDdl !== 'boolean') {
    throw new ConnectDataError('schemaHistoryStoreOnlyCapturedTablesDdl must be a boolean');
  }
  if (options.schemaHistoryStoreOnlyCapturedDatabasesDdl !== undefined &&
    typeof options.schemaHistoryStoreOnlyCapturedDatabasesDdl !== 'boolean') {
    throw new ConnectDataError('schemaHistoryStoreOnlyCapturedDatabasesDdl must be a boolean');
  }
  const schemaHistoryStore = options.schemaHistoryStore ?? (options.schemaHistoryFilePath === undefined
    ? new MemorySchemaHistoryStore()
    : new FileSchemaHistoryStore(options.schemaHistoryFilePath));
  return Object.freeze({
    flavor,
    connection: Object.freeze({
      ...options.connection,
      supportBigNumbers: true,
      bigNumberStrings: true,
      decimalNumbers: false,
      dateStrings: true,
      jsonStrings: true,
      timezone: 'Z',
    }),
    serverId: options.serverId,
    topicPrefix: options.topicPrefix,
    topicNamingStrategy: options.topicNamingStrategy ?? new DefaultTopicNamingStrategy({ topicPrefix: options.topicPrefix }),
    snapshotMode,
    snapshotter: options.snapshotter ?? createSnapshotterForMode(snapshotMode, options.snapshotterProperties),
    snapshotFetchSize,
    databaseInclude: compilePatterns(options.databaseIncludeList, 'databaseIncludeList'),
    databaseExclude: compilePatterns(options.databaseExcludeList, 'databaseExcludeList'),
    tableInclude: compilePatterns(options.tableIncludeList, 'tableIncludeList'),
    tableExclude: compilePatterns(options.tableExcludeList, 'tableExcludeList'),
    tombstonesOnDelete: options.tombstonesOnDelete ?? true,
    includeSchemaChanges,
    includeSchemaComments,
    binlogMetadataBasedSchema,
    messageKeyColumns: parseMessageKeyColumns(options.messageKeyColumns),
    provideTransactionMetadata,
    ignoreGtidOnRecovery: options.ignoreGtidOnRecovery ?? false,
    maxTransactionEvents,
    maxBufferedTransactions,
    reconnect: Object.freeze(reconnect),
    signalDataCollections: parseBinlogSignalCollections(options.signalDataCollectionList),
    incrementalSnapshotChunkSize,
    incrementalSnapshotWatermarkingStrategy,
    customConverters: Object.freeze([...(options.customConverters ?? [])]),
    customConverterFactoryRegistry: options.customConverterFactoryRegistry ?? new CustomConverterFactoryRegistry(),
    columnMappers: options.columnMappers ?? null,
    schemaHistoryStore,
    schemaHistoryStoreOnlyCapturedTablesDdl: options.schemaHistoryStoreOnlyCapturedTablesDdl ?? false,
    schemaHistoryStoreOnlyCapturedDatabasesDdl: options.schemaHistoryStoreOnlyCapturedDatabasesDdl ?? false,
  });
}

function parseBinlogSignalCollections(values: readonly string[] | undefined): readonly BinlogSignalDataCollection[] {
  if (values === undefined) return Object.freeze([]);
  if (!Array.isArray(values) || values.length === 0) {
    throw new ConnectDataError('signalDataCollectionList must contain at least one <database>.<table> identifier');
  }
  return Object.freeze(values.map((value) => {
    if (typeof value !== 'string') throw new ConnectDataError('signalDataCollectionList entries must be strings');
    const separator = value.indexOf('.');
    if (separator < 1 || separator === value.length - 1) {
      throw new ConnectDataError("signalDataCollectionList entries must use '<database>.<table>' form");
    }
    const database = value.slice(0, separator).trim();
    const table = value.slice(separator + 1).trim();
    if (database.length === 0 || table.length === 0) {
      throw new ConnectDataError("signalDataCollectionList entries must use '<database>.<table>' form");
    }
    return Object.freeze({ database, table, identifier: database + '.' + table });
  }));
}

function compilePatterns(patterns: readonly string[] | undefined, name: string): readonly RegExp[] | null {
  if (patterns === undefined) return null;
  if (!Array.isArray(patterns) || patterns.length === 0) {
    throw new ConnectDataError(name + ' must contain at least one regular expression');
  }
  try {
    return Object.freeze(patterns.map((pattern) => new RegExp('^(?:' + pattern + ')$')));
  } catch (error) {
    throw new ConnectDataError(name + ' contains an invalid regular expression', { cause: error });
  }
}

function matchesAny(patterns: readonly RegExp[], value: string): boolean {
  return patterns.some((pattern) => pattern.test(value));
}

async function readBinlogCoordinates(
  connection: Awaited<ReturnType<typeof createConnection>>,
): Promise<BinlogCoordinates> {
  let rows: BinlogStatusRow[];
  try {
    [rows] = await connection.query<BinlogStatusRow[]>('SHOW BINARY LOG STATUS');
  } catch {
    [rows] = await connection.query<BinlogStatusRow[]>('SHOW MASTER STATUS');
  }
  const status = rows[0];
  if (status === undefined || typeof status.File !== 'string' || status.File.length === 0) {
    throw new ConnectDataError('Could not read the binlog filename and position for the initial snapshot');
  }
  const position = Number(status.Position);
  if (!Number.isSafeInteger(position) || position < 4) {
    throw new ConnectDataError('The initial snapshot binlog position is invalid');
  }
  return Object.freeze({ filename: status.File, position });
}

function quoteIdentifier(identifier: string): string {
  return '`' + identifier.replace(/`/g, '``') + '`';
}

function parseBinlogTableIdentifier(identifier: string): { readonly database: string; readonly table: string } {
  const separator = identifier.indexOf('.');
  if (separator < 1 || separator === identifier.length - 1) {
    throw new ConnectDataError(`MySQL and MariaDB data collection '${identifier}' must use <database>.<table> form`);
  }
  return Object.freeze({ database: identifier.slice(0, separator), table: identifier.slice(separator + 1) });
}

function resolveIncrementalKeyColumns(
  table: SnapshotBinlogTable,
  surrogateKey: string,
  primaryKeyColumns?: readonly string[],
): readonly string[] {
  const keyColumns = surrogateKey.trim().length === 0
    ? primaryKeyColumns ?? table.schemaTable.primaryKeyColumnNames
    : surrogateKey.split(',').map((column) => column.trim()).filter((column) => column.length > 0);
  if (keyColumns.length === 0) {
    throw new ConnectDataError(`MySQL and MariaDB incremental snapshots require a primary key for '${table.database}.${table.name}'`);
  }
  for (const name of keyColumns) {
    if (!table.columns.some((column) => column.COLUMN_NAME === name)) {
      throw new ConnectDataError(`Incremental snapshot key column '${name}' is not present in '${table.database}.${table.name}'`);
    }
  }
  return Object.freeze([...keyColumns]);
}

function buildBinlogChunkPredicate(
  keyColumns: readonly string[],
  startKey: readonly unknown[] | null,
  maximumKey: readonly unknown[],
  additionalCondition: string,
): { readonly sql: string; readonly values: readonly unknown[] } {
  const tuple = `(${keyColumns.map(quoteIdentifier).join(', ')})`;
  const placeholders = `(${keyColumns.map(() => '?').join(', ')})`;
  const clauses: string[] = [];
  const values: unknown[] = [];
  if (additionalCondition.trim().length > 0) clauses.push(`(${additionalCondition})`);
  if (startKey !== null) {
    if (startKey.length !== keyColumns.length) throw new ConnectDataError('Incremental snapshot start key has the wrong number of values');
    clauses.push(`${tuple} > ${placeholders}`);
    values.push(...startKey);
  }
  if (maximumKey.length !== keyColumns.length) throw new ConnectDataError('Incremental snapshot maximum key has the wrong number of values');
  clauses.push(`${tuple} <= ${placeholders}`);
  values.push(...maximumKey);
  return Object.freeze({ sql: clauses.join(' AND '), values: Object.freeze(values) });
}

function createBinlogIncrementalSnapshotContext(
  offset?: SourceOffset,
): IncrementalSnapshotContext<string> {
  const options = {
    encodeKeys: encodeBinlogSnapshotKeys,
    decodeKeys: decodeBinlogSnapshotKeys,
    cloneKeys: (keys: readonly unknown[] | null): readonly unknown[] | null =>
      keys === null ? null : decodeBinlogSnapshotKeys(encodeBinlogSnapshotKeys(keys)),
  };
  return offset === undefined
    ? new IncrementalSnapshotContext(options)
    : IncrementalSnapshotContext.load(offset, options);
}

function encodeBinlogSnapshotKeys(keys: readonly unknown[] | null): string {
  return JSON.stringify(keys === null ? null : keys.map(encodeBinlogKeyValue));
}

function decodeBinlogSnapshotKeys(value: string): readonly unknown[] | null {
  let parsed: unknown;
  try {
    parsed = JSON.parse(value) as unknown;
  } catch (error) {
    throw new ConnectDataError('MySQL incremental snapshot key contains invalid JSON', { cause: error });
  }
  if (parsed === null) return null;
  if (!Array.isArray(parsed)) throw new ConnectDataError('MySQL incremental snapshot key must be an array or null');
  return Object.freeze(parsed.map(decodeBinlogKeyValue));
}

function encodeBinlogKeyValue(value: unknown): unknown {
  if (typeof value === 'bigint') return { $dbz: 'bigint', value: value.toString() };
  if (Buffer.isBuffer(value) || value instanceof Uint8Array) {
    return { $dbz: 'bytes', value: Buffer.from(value).toString('base64') };
  }
  if (value instanceof Date) return { $dbz: 'date', value: value.toISOString() };
  if (Array.isArray(value)) return value.map(encodeBinlogKeyValue);
  if (typeof value === 'object' && value !== null) {
    const entry = value as Record<string, unknown>;
    const encoded: Record<string, unknown> = {};
    for (const name of Object.keys(entry).sort()) encoded[name] = encodeBinlogKeyValue(entry[name]);
    return encoded;
  }
  return value;
}

function decodeBinlogKeyValue(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(decodeBinlogKeyValue);
  if (typeof value !== 'object' || value === null) return value;
  const entry = value as Record<string, unknown>;
  if (entry.$dbz === 'bigint' && typeof entry.value === 'string') return BigInt(entry.value);
  if (entry.$dbz === 'bytes' && typeof entry.value === 'string') return Buffer.from(entry.value, 'base64');
  if (entry.$dbz === 'date' && typeof entry.value === 'string') return new Date(entry.value);
  const decoded: Record<string, unknown> = {};
  for (const [name, nested] of Object.entries(entry)) decoded[name] = decodeBinlogKeyValue(nested);
  return decoded;
}

function serializeBinlogKey(values: readonly unknown[]): string {
  return JSON.stringify(values.map(encodeBinlogKeyValue));
}

function signalValueAsString(value: unknown): string | null {
  if (typeof value === 'string') return value;
  if (typeof value === 'number' || typeof value === 'bigint') return String(value);
  if (Buffer.isBuffer(value) || value instanceof Uint8Array) return Buffer.from(value).toString('utf8');
  return null;
}

async function delay(milliseconds: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted) return;
  await new Promise<void>((resolve) => {
    const timer = setTimeout(() => {
      signal.removeEventListener('abort', onAbort);
      resolve();
    }, milliseconds);
    const onAbort = (): void => {
      clearTimeout(timer);
      resolve();
    };
    signal.addEventListener('abort', onAbort, { once: true });
  });
}

async function readCapturedTables(
  connection: Awaited<ReturnType<typeof createConnection>>,
  options: NormalizedBinlogOptions,
  signal?: AbortSignal,
  includeDdl = false,
): Promise<readonly SnapshotBinlogTable[]> {
  const [tableRows] = await connection.query<SnapshotTableRow[]>(
    'SELECT t.TABLE_SCHEMA, t.TABLE_NAME, t.TABLE_COMMENT, s.DEFAULT_CHARACTER_SET_NAME ' +
    'FROM INFORMATION_SCHEMA.TABLES t LEFT JOIN INFORMATION_SCHEMA.SCHEMATA s ' +
    'ON s.SCHEMA_NAME = t.TABLE_SCHEMA ' +
    "WHERE t.TABLE_TYPE = 'BASE TABLE' " +
    'ORDER BY t.TABLE_SCHEMA, t.TABLE_NAME',
  );
  const [columnRows] = await connection.query<SnapshotColumnRow[]>(
    'SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, CHARACTER_MAXIMUM_LENGTH, ' +
    'NUMERIC_PRECISION, NUMERIC_SCALE, DATETIME_PRECISION, ORDINAL_POSITION, IS_NULLABLE, COLUMN_DEFAULT, ' +
    'EXTRA, GENERATION_EXPRESSION, COLUMN_KEY, COLLATION_NAME, CHARACTER_SET_NAME, COLUMN_COMMENT ' +
    'FROM INFORMATION_SCHEMA.COLUMNS ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION',
  );
  const columnsByTable = new Map<string, SnapshotColumnRow[]>();
  for (const column of columnRows) {
    const key = tableKey(column.TABLE_SCHEMA, column.TABLE_NAME);
    const columns = columnsByTable.get(key) ?? [];
    columns.push(column);
    columnsByTable.set(key, columns);
  }
  const tables: SnapshotBinlogTable[] = [];
  for (const row of tableRows) {
    if (signal?.aborted) throw signal.reason;
    if (!isStoredSchemaHistoryTable(options, row.TABLE_SCHEMA, row.TABLE_NAME)) continue;
    const columns = columnsByTable.get(tableKey(row.TABLE_SCHEMA, row.TABLE_NAME)) ?? [];
    if (columns.length === 0) continue;
    let ddl: string | null = null;
    if (includeDdl) {
      const [ddlRows] = await connection.query<RowDataPacket[]>(
        `SHOW CREATE TABLE ${quoteIdentifier(row.TABLE_SCHEMA)}.${quoteIdentifier(row.TABLE_NAME)}`,
      );
      const statement = ddlRows[0] === undefined ? undefined : Object.values(ddlRows[0])[1];
      if (typeof statement === 'string') ddl = statement;
    }
    const primaryKeyColumnNames = columns.filter((column) => column.COLUMN_KEY === 'PRI')
      .map((column) => column.COLUMN_NAME);
    tables.push(Object.freeze({
      database: row.TABLE_SCHEMA,
      name: row.TABLE_NAME,
      ...(ddl === null ? {} : { ddl }),
      schemaTable: schemaTableFromRows(row, columns, primaryKeyColumnNames, options.includeSchemaComments),
      nativeTypes: Object.freeze(columns.map((column) => mysqlNativeType(column.DATA_TYPE))),
      columns: Object.freeze(columns.map((column): ColumnSchema => ({
        COLUMN_NAME: column.COLUMN_NAME,
        COLUMN_TYPE: column.COLUMN_TYPE,
        COLLATION_NAME: column.COLLATION_NAME,
        CHARACTER_SET_NAME: column.CHARACTER_SET_NAME,
        COLUMN_COMMENT: column.COLUMN_COMMENT,
        UNSIGNED: /\bunsigned\b/i.test(column.COLUMN_TYPE),
        ...(parseEnumValues(column.COLUMN_TYPE) === null
          ? {}
          : { ENUM_VALUES: [...parseEnumValues(column.COLUMN_TYPE)!] }),
      }))),
    }));
  }
  return Object.freeze(tables);
}

async function readSchemaTable(
  connection: Awaited<ReturnType<typeof createConnection>>,
  database: string,
  name: string,
  includeComments: boolean,
): Promise<SchemaChangeTable | null> {
  const [tableRows] = await connection.query<SnapshotTableRow[]>(
    'SELECT t.TABLE_SCHEMA, t.TABLE_NAME, t.TABLE_COMMENT, s.DEFAULT_CHARACTER_SET_NAME ' +
    'FROM INFORMATION_SCHEMA.TABLES t LEFT JOIN INFORMATION_SCHEMA.SCHEMATA s ' +
    'ON s.SCHEMA_NAME = t.TABLE_SCHEMA ' +
    "WHERE t.TABLE_TYPE = 'BASE TABLE' AND t.TABLE_SCHEMA = ? AND t.TABLE_NAME = ?",
    [database, name],
  );
  const tableRow = tableRows[0];
  if (tableRow === undefined) return null;
  const [columnRows] = await connection.query<SnapshotColumnRow[]>(
    'SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, CHARACTER_MAXIMUM_LENGTH, ' +
    'NUMERIC_PRECISION, NUMERIC_SCALE, DATETIME_PRECISION, ORDINAL_POSITION, IS_NULLABLE, COLUMN_DEFAULT, ' +
    'EXTRA, GENERATION_EXPRESSION, COLUMN_KEY, COLLATION_NAME, CHARACTER_SET_NAME, COLUMN_COMMENT ' +
    'FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ' +
    'ORDER BY ORDINAL_POSITION',
    [database, name],
  );
  if (columnRows.length === 0) return null;
  const primaryKeyColumnNames = columnRows.filter((column) => column.COLUMN_KEY === 'PRI')
    .map((column) => column.COLUMN_NAME);
  return schemaTableFromRows(tableRow, columnRows, primaryKeyColumnNames, includeComments);
}

function isIncludedTable(options: NormalizedBinlogOptions, database: string, table: string): boolean {
  const fullName = database + '.' + table;
  if (SYSTEM_DATABASES.has(database.toLowerCase())) return false;
  if (options.databaseInclude !== null && !matchesAny(options.databaseInclude, database)) return false;
  if (options.databaseExclude !== null && matchesAny(options.databaseExclude, database)) return false;
  if (options.tableInclude !== null && !matchesAny(options.tableInclude, fullName)) return false;
  return options.tableExclude === null || !matchesAny(options.tableExclude, fullName);
}

function isStoredSchemaHistoryTable(
  options: NormalizedBinlogOptions,
  database: string,
  table: string,
): boolean {
  if (SYSTEM_DATABASES.has(database.toLowerCase())) return false;
  if (options.schemaHistoryStoreOnlyCapturedDatabasesDdl) {
    if (options.databaseInclude !== null && !matchesAny(options.databaseInclude, database)) return false;
    if (options.databaseExclude !== null && matchesAny(options.databaseExclude, database)) return false;
  }
  return !options.schemaHistoryStoreOnlyCapturedTablesDdl || isIncludedTable(options, database, table);
}

type BinlogDdlChange =
  | { readonly kind: 'database'; readonly database: string }
  | {
      readonly kind: 'table';
      readonly type: 'CREATE' | 'ALTER' | 'DROP';
      readonly database: string;
      readonly name: string;
      readonly previous?: { readonly database: string; readonly name: string };
    };

interface DdlToken {
  readonly value: string;
  readonly kind: 'identifier' | 'literal' | 'symbol';
}

function parseBinlogDdl(sql: string, defaultDatabase: string): readonly BinlogDdlChange[] {
  const tokens = tokenizeDdl(sql);
  let index = 0;
  const peek = () => tokens[index];
  const take = () => tokens[index++];
  const takeKeyword = (keyword: string) => {
    if (peek()?.kind === 'identifier' && peek()?.value.toUpperCase() === keyword) {
      index++;
      return true;
    }
    return false;
  };
  const skipIfNotExists = () => {
    if (!takeKeyword('IF')) return;
    if (!takeKeyword('NOT') || !takeKeyword('EXISTS')) index = tokens.length;
  };
  const skipIfExists = () => {
    if (!takeKeyword('IF')) return;
    if (!takeKeyword('EXISTS')) index = tokens.length;
  };
  const readIdentifier = (): string | null => {
    const token = take();
    return token?.kind === 'identifier' ? token.value : null;
  };
  const readQualifiedName = (): { database: string; name: string } | null => {
    const parts: string[] = [];
    const first = readIdentifier();
    if (first === null) return null;
    parts.push(first);
    while (peek()?.kind === 'symbol' && peek()?.value === '.' && parts.length < 3) {
      index++;
      const part = readIdentifier();
      if (part === null) return null;
      parts.push(part);
    }
    return parts.length === 1
      ? { database: defaultDatabase, name: parts[0]! }
      : { database: parts[parts.length - 2]!, name: parts[parts.length - 1]! };
  };
  const command = readIdentifier()?.toUpperCase();
  if (command === 'CREATE') {
    takeKeyword('TEMPORARY');
    if (takeKeyword('OR')) takeKeyword('REPLACE');
    const objectType = readIdentifier()?.toUpperCase();
    if (objectType === 'DATABASE' || objectType === 'SCHEMA') {
      skipIfNotExists();
      const database = readIdentifier();
      return database === null ? [] : [{ kind: 'database', database }];
    }
    if (objectType !== 'TABLE') return [];
    skipIfNotExists();
    const target = readQualifiedName();
    return target === null ? [] : [{ kind: 'table', type: 'CREATE', ...target }];
  }

  if (command === 'ALTER') {
    if (takeKeyword('ONLINE') || takeKeyword('OFFLINE') || takeKeyword('IGNORE')) {
      if (takeKeyword('ONLINE') || takeKeyword('OFFLINE') || takeKeyword('IGNORE')) {
        // MySQL accepts operation modifiers in either order.
      }
    }
    const objectType = readIdentifier()?.toUpperCase();
    if (objectType === 'DATABASE' || objectType === 'SCHEMA') {
      const database = readIdentifier();
      return database === null ? [] : [{ kind: 'database', database }];
    }
    if (objectType !== 'TABLE') return [];
    const original = readQualifiedName();
    if (original === null) return [];
    let depth = 0;
    let renameTargetIndex: number | null = null;
    for (let cursor = index; cursor < tokens.length - 2; cursor++) {
      const token = tokens[cursor]!;
      if (token.kind === 'symbol' && (token.value === '(' || token.value === '[')) {
        depth++;
        continue;
      }
      if (token.kind === 'symbol' && (token.value === ')' || token.value === ']')) {
        depth = Math.max(0, depth - 1);
        continue;
      }
      if (depth !== 0 || token.kind !== 'identifier' || token.value.toUpperCase() !== 'RENAME') continue;
      const operation = tokens[cursor + 1];
      if (operation?.kind === 'identifier' && ['TO', 'AS'].includes(operation.value.toUpperCase())) {
        renameTargetIndex = cursor + 2;
        break;
      }
    }
    if (renameTargetIndex !== null) {
      index = renameTargetIndex;
      const target = readQualifiedName();
      if (target !== null) return [{ kind: 'table', type: 'ALTER', ...target, previous: original }];
    }
    return [{ kind: 'table', type: 'ALTER', ...original }];
  }

  if (command === 'DROP') {
    takeKeyword('TEMPORARY');
    const objectType = readIdentifier()?.toUpperCase();
    if (objectType === 'DATABASE' || objectType === 'SCHEMA') {
      skipIfExists();
      const database = readIdentifier();
      return database === null ? [] : [{ kind: 'database', database }];
    }
    if (objectType !== 'TABLE') return [];
    skipIfExists();
    const changes: BinlogDdlChange[] = [];
    while (index < tokens.length) {
      const target = readQualifiedName();
      if (target === null) break;
      changes.push({ kind: 'table', type: 'DROP', ...target });
      if (peek()?.kind !== 'symbol' || peek()?.value !== ',') break;
      index++;
    }
    return Object.freeze(changes);
  }

  if (command === 'RENAME' && takeKeyword('TABLE')) {
    const changes: BinlogDdlChange[] = [];
    while (index < tokens.length) {
      const previous = readQualifiedName();
      if (!takeKeyword('TO') && !takeKeyword('AS')) break;
      const target = readQualifiedName();
      if (target === null) break;
      changes.push({ kind: 'table', type: 'ALTER', ...target, ...(previous === null ? {} : { previous }) });
      if (peek()?.kind !== 'symbol' || peek()?.value !== ',') break;
      index++;
    }
    return Object.freeze(changes);
  }

  return [];
}

function tokenizeDdl(sql: string): readonly DdlToken[] {
  const tokens: DdlToken[] = [];
  let index = 0;
  while (index < sql.length) {
    const char = sql[index]!;
    if (/\s/.test(char)) {
      index++;
      continue;
    }
    if (char === '#') {
      while (index < sql.length && sql[index] !== '\n') index++;
      continue;
    }
    if (char === '-' && sql[index + 1] === '-' && /\s/.test(sql[index + 2] ?? ' ')) {
      while (index < sql.length && sql[index] !== '\n') index++;
      continue;
    }
    if (char === '/' && sql[index + 1] === '*') {
      index += 2;
      while (index < sql.length && !(sql[index] === '*' && sql[index + 1] === '/')) index++;
      index = Math.min(sql.length, index + 2);
      continue;
    }
    if (char === '`' || char === '"' || char === "'") {
      const quote = char;
      index++;
      let value = '';
      let closed = false;
      while (index < sql.length) {
        const next = sql[index++]!;
        if (next === '\\' && index < sql.length) {
          value += sql[index++]!;
        } else if (next === quote) {
          if (sql[index] === quote) {
            value += quote;
            index++;
          } else {
            closed = true;
            break;
          }
        } else {
          value += next;
        }
      }
      if (!closed) return Object.freeze(tokens);
      tokens.push({ value, kind: quote === "'" ? 'literal' : 'identifier' });
      continue;
    }
    if (char === '.' || char === ',' || char === ';') {
      tokens.push({ value: char, kind: 'symbol' });
      index++;
      continue;
    }
    if (/[()[\]]/.test(char)) {
      tokens.push({ value: char, kind: 'symbol' });
      index++;
      continue;
    }
    const start = index;
    while (index < sql.length && !/\s|[.,;()[\]`"']/.test(sql[index]!)) index++;
    if (index === start) index++;
    else tokens.push({ value: sql.slice(start, index), kind: 'identifier' });
  }
  return Object.freeze(tokens);
}

async function inspectServer(
  options: NormalizedBinlogOptions,
  previousOffset: SourceOffset | null,
): Promise<SourceServerState> {
  const connection = await optionalMysql2Promise.createConnection(options.connection);
  try {
    const [variableRows] = await connection.query<VariableRow[]>('SHOW GLOBAL VARIABLES');
    const variables = new Map(variableRows.map((row) => [row.Variable_name.toLowerCase(), row.Value]));
    if ((variables.get('log_bin') ?? '').toLowerCase() !== 'on') {
      throw new ConnectDataError('The MySQL binary log is disabled; enable log_bin before starting capture');
    }
    if ((variables.get('binlog_format') ?? '').toUpperCase() !== 'ROW') {
      throw new ConnectDataError('binlog_format must be ROW for Debezium change event capture');
    }
    if ((variables.get('binlog_row_image') ?? '').toUpperCase() !== 'FULL') {
      throw new ConnectDataError('binlog_row_image must be FULL for this connector implementation');
    }
    if (options.binlogMetadataBasedSchema &&
      (variables.get('binlog_row_metadata') ?? '').toUpperCase() !== 'FULL') {
      throw new ConnectDataError(
        'binlog.metadata.based.schema requires the source server to use binlog_row_metadata=FULL',
      );
    }
    const serverId = Number(variables.get('server_id'));
    if (!Number.isSafeInteger(serverId) || serverId < 0) {
      throw new ConnectDataError('Could not read the source server_id');
    }
    if (serverId === options.serverId) {
      throw new ConnectDataError('The binlog client serverId must differ from the source server_id');
    }
    const [keyRows] = await connection.query<PrimaryKeyRow[]>(
      'SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME ' +
      'FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE ' +
      "WHERE CONSTRAINT_NAME = 'PRIMARY' " +
      'ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION',
    );
    const primaryKeyColumns = new Map<string, string[]>();
    for (const row of keyRows) {
      const key = tableKey(row.TABLE_SCHEMA, row.TABLE_NAME);
      const names = primaryKeyColumns.get(key) ?? [];
      names.push(row.COLUMN_NAME);
      primaryKeyColumns.set(key, names);
    }
    const primaryKeys = new Map([...primaryKeyColumns].map(([key, names]) => [key, Object.freeze(names)]));
    const savedPositionAvailable = options.snapshotMode === 'when_needed' && previousOffset !== null
      ? await checkSavedBinlogPosition(connection, previousOffset)
      : null;
    return {
      serverId,
      primaryKeys,
      schemaTables: new Map(),
      savedPositionAvailable,
    };
  } finally {
    await connection.end();
  }
}

async function checkSavedBinlogPosition(
  connection: Awaited<ReturnType<typeof createConnection>>,
  offset: SourceOffset,
): Promise<boolean | null> {
  const gtids = offset.gtids;
  if (typeof gtids === 'string' && gtids.length > 0) {
    try {
      const [rows] = await connection.query<GtidResumeCheckRow[]>(
        'SELECT GTID_SUBSET(@@GLOBAL.gtid_purged, ?) AS resumable',
        [gtids],
      );
      const result = rows[0]?.resumable;
      if (result !== undefined) return result === true || result === 1 || result === '1';
    } catch {
      // MariaDB and servers with restricted GTID inspection can still be checked by binlog filename.
    }
  }

  const filename = offset.file;
  if (typeof filename !== 'string' || filename.length === 0) return false;
  const rawPosition = offset.pos;
  const position = typeof rawPosition === 'number'
    ? rawPosition
    : typeof rawPosition === 'bigint' || typeof rawPosition === 'string'
      ? Number(rawPosition)
      : NaN;
  if (!Number.isSafeInteger(position) || position < 4) return false;

  try {
    const [rows] = await connection.query<BinlogFileRow[]>('SHOW BINARY LOGS');
    const savedFile = rows.find((row) => row.Log_name === filename);
    if (savedFile === undefined) return false;
    const size = Number(savedFile.File_size);
    return !Number.isSafeInteger(size) || size >= position;
  } catch {
    return null;
  }
}

function isIncompleteSnapshotOffset(offset: SourceOffset): boolean {
  return offset.snapshot === true || offset.snapshot === 'true' ||
    offset.snapshot === 'first' || offset.snapshot === 'first_in_data_collection';
}

function offsetStartOptions(offset: SourceOffset | null, ignoreGtidSet = false): {
  readonly filename?: string;
  readonly position?: number;
  readonly gtidSet?: string;
  readonly startAtEnd?: boolean;
} {
  if (offset === null) return { startAtEnd: true };
  const gtidSet = offset.gtids;
  if (!ignoreGtidSet && typeof gtidSet === 'string' && gtidSet.length > 0) return { gtidSet };
  const filename = offset.file;
  const position = offset.pos;
  if (typeof filename !== 'string' || filename.length === 0) {
    throw new ConnectDataError('Saved binlog offset is missing its filename');
  }
  const parsedPosition = typeof position === 'number'
    ? position
    : typeof position === 'bigint'
      ? Number(position)
      : typeof position === 'string'
        ? Number(position)
        : NaN;
  if (!Number.isSafeInteger(parsedPosition) || parsedPosition < 4) {
    throw new ConnectDataError('Saved binlog offset has an invalid position');
  }
  return { filename, position: parsedPosition };
}

function sourceInfoSchema(flavor: BinlogConnectorFlavor): Schema {
  const optionalString = Schema.primitive('string', { optional: true });
  const optionalLong = Schema.primitive('int64', { optional: true });
  const snapshot = Schema.primitive('string', {
    name: 'io.debezium.data.Enum',
    version: 1,
    optional: true,
    defaultValue: 'false',
    parameters: {
      allowed: 'true,first,first_in_data_collection,last_in_data_collection,last,false,incremental',
    },
  });
  return Schema.struct([
    { name: 'version', schema: Schema.STRING_SCHEMA },
    { name: 'connector', schema: Schema.STRING_SCHEMA },
    { name: 'name', schema: Schema.STRING_SCHEMA },
    { name: 'ts_ms', schema: Schema.INT64_SCHEMA },
    { name: 'snapshot', schema: snapshot },
    { name: 'db', schema: Schema.STRING_SCHEMA },
    { name: 'sequence', schema: optionalString },
    { name: 'ts_us', schema: optionalLong },
    { name: 'ts_ns', schema: optionalLong },
    { name: 'table', schema: optionalString },
    { name: 'server_id', schema: Schema.INT64_SCHEMA },
    { name: 'gtid', schema: optionalString },
    { name: 'file', schema: Schema.STRING_SCHEMA },
    { name: 'pos', schema: Schema.INT64_SCHEMA },
    { name: 'row', schema: Schema.INT32_SCHEMA },
    { name: 'thread', schema: optionalLong },
    { name: 'query', schema: optionalString },
  ], {
    name: 'io.debezium.connector.' + flavor + '.Source',
    version: 1,
  });
}

function schemaTableFromRows(
  tableRow: SnapshotTableRow,
  columnRows: readonly SnapshotColumnRow[],
  primaryKeyColumnNames: readonly string[],
  includeComments: boolean,
): SchemaChangeTable {
  return Object.freeze({
    database: tableRow.TABLE_SCHEMA,
    name: tableRow.TABLE_NAME,
    defaultCharsetName: tableRow.DEFAULT_CHARACTER_SET_NAME,
    primaryKeyColumnNames: Object.freeze([...primaryKeyColumnNames]),
    columns: Object.freeze(columnRows.map((column) => {
      const typeName = column.DATA_TYPE.toLowerCase();
      const rawLength = numericMetadata(column.CHARACTER_MAXIMUM_LENGTH) ??
        numericMetadata(column.NUMERIC_PRECISION) ?? numericMetadata(column.DATETIME_PRECISION);
      const length = rawLength === null ? null : Math.min(rawLength, 2_147_483_647);
      const scale = numericMetadata(column.NUMERIC_SCALE);
      return Object.freeze({
        name: column.COLUMN_NAME,
        jdbcType: mysqlJdbcType(typeName),
        typeName,
        typeExpression: column.COLUMN_TYPE,
        charsetName: column.CHARACTER_SET_NAME,
        ...(length === null ? {} : { length }),
        ...(scale === null ? {} : { scale }),
        position: numericMetadata(column.ORDINAL_POSITION) ?? 0,
        optional: column.IS_NULLABLE === 'YES',
        autoIncremented: /\bauto_increment\b/i.test(column.EXTRA),
        generated: column.GENERATION_EXPRESSION.length > 0 || /\bgenerated\b/i.test(column.EXTRA),
        comment: includeComments ? column.COLUMN_COMMENT : null,
        defaultValueExpression: column.COLUMN_DEFAULT,
        enumValues: parseEnumValues(column.COLUMN_TYPE),
      });
    })),
    comment: includeComments ? tableRow.TABLE_COMMENT : null,
  });
}

function serializeSchemaHistoryTableChange(
  type: SchemaHistoryTableChange['type'],
  database: string,
  name: string,
  table: SchemaChangeTable | null,
  previous?: { readonly database: string; readonly name: string },
): SchemaHistoryTableChange {
  const serializedTable: SchemaHistoryTableSchema | undefined = table === null
    ? undefined
    : Object.freeze({
      defaultCharsetName: table.defaultCharsetName ?? null,
      comment: table.comment ?? null,
      primaryKeyColumnNames: Object.freeze([...table.primaryKeyColumnNames]),
      columns: Object.freeze(table.columns.map((column) => Object.freeze({
        name: column.name,
        jdbcType: column.jdbcType,
        ...(column.nativeType == null ? {} : { nativeType: column.nativeType }),
        typeName: column.typeName,
        ...(column.typeExpression == null ? {} : { typeExpression: column.typeExpression }),
        ...(column.charsetName == null ? {} : { charsetName: column.charsetName }),
        ...(column.length == null ? {} : { length: column.length }),
        ...(column.scale == null ? {} : { scale: column.scale }),
        position: column.position,
        ...(column.optional == null ? {} : { optional: column.optional }),
        ...(column.autoIncremented == null ? {} : { autoIncremented: column.autoIncremented }),
        ...(column.generated == null ? {} : { generated: column.generated }),
        ...(column.comment == null ? {} : { comment: column.comment }),
        hasDefaultValue: column.defaultValueExpression != null,
        ...(column.defaultValueExpression == null ? {} : { defaultValueExpression: column.defaultValueExpression }),
        ...(column.enumValues == null ? {} : { enumValues: Object.freeze([...column.enumValues]) }),
      }))),
      attributes: Object.freeze([]),
    });
  return Object.freeze({
    type,
    id: quoteSchemaHistoryTableId(database, name),
    ...(previous === undefined ? {} : { previousId: quoteSchemaHistoryTableId(previous.database, previous.name) }),
    ...(serializedTable === undefined ? {} : { table: serializedTable }),
  });
}

function schemaTableFromHistory(
  history: SchemaHistoryTableSchema,
  database: string,
  name: string,
): SchemaChangeTable {
  return Object.freeze({
    database,
    name,
    ...(history.defaultCharsetName === undefined ? {} : { defaultCharsetName: history.defaultCharsetName }),
    ...(history.comment === undefined ? {} : { comment: history.comment }),
    primaryKeyColumnNames: Object.freeze([...history.primaryKeyColumnNames]),
    columns: Object.freeze(history.columns.map((column) => Object.freeze({ ...column }))),
  });
}

function binlogHistoryPositionAtOrBefore(recorded: SourceOffset, desired: SourceOffset): boolean {
  const recordedGtids = typeof recorded.gtids === 'string' && recorded.gtids.length > 0 ? recorded.gtids : null;
  const desiredGtids = typeof desired.gtids === 'string' && desired.gtids.length > 0 ? desired.gtids : null;
  if (desiredGtids !== null) {
    if (recordedGtids === null) return true;
    const mariaDbPosition = isMariaDbGtidPosition(recordedGtids) && isMariaDbGtidPosition(desiredGtids);
    if (mariaDbPosition) {
      const recordedEntries = recordedGtids.split(',');
      const desiredSet = optionalVlaskyZongji.MariadbGtidPosition.parse(desiredGtids);
      if (recordedGtids !== desiredGtids) {
        return recordedEntries.every((gtid) => desiredSet.covers(gtid));
      }
      if (!isSnapshotHistoryPosition(recorded) && isSnapshotHistoryPosition(desired)) return false;
      return (sourcePositionNumber(recorded.row) ?? 0) <=
        (sourcePositionNumber(desired.row) ?? Number.MAX_SAFE_INTEGER);
    }
    const recordedSet = optionalVlaskyZongji.GtidSet.parse(recordedGtids).toString();
    const desiredSet = optionalVlaskyZongji.GtidSet.parse(desiredGtids).toString();
    if (recordedSet !== desiredSet) {
      return mysqlGtidSetIsContainedWithin(recordedSet, desiredSet);
    }
    if (!isSnapshotHistoryPosition(recorded) && isSnapshotHistoryPosition(desired)) return false;
    return (sourcePositionNumber(recorded.row) ?? 0) <=
      (sourcePositionNumber(desired.row) ?? Number.MAX_SAFE_INTEGER);
  }
  if (recordedGtids !== null) return false;

  const recordedFile = typeof recorded.file === 'string' ? recorded.file : null;
  const desiredFile = typeof desired.file === 'string' ? desired.file : null;
  if (recordedFile !== null && desiredFile !== null && recordedFile !== desiredFile) {
    const recordedParts = /^(.*?)(\d+)$/.exec(recordedFile);
    const desiredParts = /^(.*?)(\d+)$/.exec(desiredFile);
    if (recordedParts === null || desiredParts === null || recordedParts[1] !== desiredParts[1]) return true;
    const recordedSequence = Number(recordedParts[2]);
    const desiredSequence = Number(desiredParts[2]);
    if (recordedSequence !== desiredSequence) return recordedSequence < desiredSequence;
  }
  const recordedPosition = sourcePositionNumber(recorded.pos);
  const desiredPosition = sourcePositionNumber(desired.pos);
  if (recordedPosition === null || desiredPosition === null) return true;
  if (recordedPosition !== desiredPosition) return recordedPosition < desiredPosition;
  const recordedRow = sourcePositionNumber(recorded.row) ?? 0;
  const desiredRow = sourcePositionNumber(desired.row) ?? Number.MAX_SAFE_INTEGER;
  return recordedRow <= desiredRow;
}

function isMariaDbGtidPosition(value: string): boolean {
  return /^\d+-\d+-\d+(?:,\d+-\d+-\d+)*$/.test(value);
}

function mysqlGtidSetIsContainedWithin(recorded: string, desired: string): boolean {
  const recordedIntervals = parseMysqlGtidSet(recorded);
  const desiredIntervals = parseMysqlGtidSet(desired);
  for (const [source, intervals] of recordedIntervals) {
    const candidates = desiredIntervals.get(source) ?? [];
    for (const interval of intervals) {
      let next = interval.start;
      for (const candidate of candidates) {
        if (candidate.end < next) continue;
        if (candidate.start > next) break;
        if (candidate.end >= interval.end) {
          next = interval.end + 1n;
          break;
        }
        next = candidate.end + 1n;
      }
      if (next <= interval.end) return false;
    }
  }
  return true;
}

function parseMysqlGtidSet(value: string): Map<string, { start: bigint; end: bigint }[]> {
  const result = new Map<string, { start: bigint; end: bigint }[]>();
  for (const entry of value.split(',')) {
    const [uuid, ...parts] = entry.split(':');
    if (uuid === undefined || uuid.length === 0) continue;
    let tag = '';
    for (const part of parts) {
      const range = /^(\d+)(?:-(\d+))?$/.exec(part);
      if (range === null) {
        tag = part;
        continue;
      }
      const start = BigInt(range[1]!);
      const end = BigInt(range[2] ?? range[1]!);
      const key = uuid + '\u0000' + tag;
      const intervals = result.get(key) ?? [];
      intervals.push({ start, end });
      result.set(key, intervals);
    }
  }
  for (const intervals of result.values()) intervals.sort((left, right) =>
    left.start < right.start ? -1 : left.start > right.start ? 1 : 0);
  return result;
}

function sourcePositionNumber(value: unknown): number | null {
  if (typeof value === 'number' && Number.isFinite(value)) return value;
  if (typeof value === 'bigint') {
    const number = Number(value);
    return Number.isSafeInteger(number) ? number : null;
  }
  if (typeof value === 'string' && /^\d+$/.test(value)) {
    const number = Number(value);
    return Number.isSafeInteger(number) ? number : null;
  }
  return null;
}

function isSnapshotHistoryPosition(position: SourceOffset): boolean {
  return position.snapshot === true || position.snapshot === 'true' || position.snapshot === 'last';
}

function numericMetadata(value: number | string | null): number | null {
  if (value === null) return null;
  const parsed = typeof value === 'number' ? value : Number(value);
  return Number.isSafeInteger(parsed) && parsed >= 0 ? parsed : null;
}

function mysqlJdbcType(typeName: string): number {
  switch (typeName.toLowerCase()) {
    case 'tinyint': return -6;
    case 'smallint': return 5;
    case 'mediumint':
    case 'int':
    case 'integer':
    case 'year': return 4;
    case 'bigint': return -5;
    case 'float': return 6;
    case 'double':
    case 'real': return 8;
    case 'decimal':
    case 'numeric': return 3;
    case 'date': return 91;
    case 'time': return 92;
    case 'datetime':
    case 'timestamp': return 93;
    case 'binary': return -2;
    case 'varbinary': return -3;
    case 'tinyblob':
    case 'blob':
    case 'mediumblob':
    case 'longblob': return 2004;
    case 'tinytext':
    case 'text':
    case 'mediumtext':
    case 'longtext': return -1;
    case 'json':
    case 'geometry':
    case 'point':
    case 'linestring':
    case 'polygon':
    case 'multipoint':
    case 'multilinestring':
    case 'multipolygon':
    case 'geometrycollection': return 1111;
    default: return 12;
  }
}

function parseEnumValues(columnType: string): readonly string[] | null {
  const match = /^(?:enum|set)\s*\((.*)\)$/is.exec(columnType.trim());
  if (match === null) return null;
  const body = match[1]!;
  const values: string[] = [];
  let index = 0;
  while (index < body.length) {
    while (/\s|,/.test(body[index] ?? '')) index++;
    if (index >= body.length || body[index] !== "'") return null;
    index++;
    let value = '';
    let closed = false;
    while (index < body.length) {
      const char = body[index++]!;
      if (char === '\\' && index < body.length) {
        value += body[index++]!;
      } else if (char === "'") {
        if (body[index] === "'") {
          value += "'";
          index++;
        } else {
          closed = true;
          break;
        }
      } else {
        value += char;
      }
    }
    if (!closed) return null;
    values.push(value);
    while (/\s/.test(body[index] ?? '')) index++;
    if (index < body.length && body[index] !== ',') return null;
  }
  return values.length === 0 ? null : Object.freeze(values);
}

function columnSchema(column: ColumnSchema, optional: boolean): Schema {
  const type = column.COLUMN_TYPE.toLowerCase();
  const unsigned = column.UNSIGNED === true || /\bunsigned\b/.test(type);
  if (/^tinyint\b/.test(type)) return Schema.primitive('int16', { optional: true });
  if (/^smallint\b/.test(type)) return Schema.primitive(unsigned ? 'int32' : 'int16', { optional: true });
  if (/^mediumint\b/.test(type)) return Schema.primitive('int32', { optional: true });
  if (/^(int|integer)\b/.test(type)) return Schema.primitive(unsigned ? 'int64' : 'int32', { optional: true });
  if (/^bigint\b/.test(type)) return unsigned ? decimalSchema(0) : Schema.primitive('int64', { optional: true });
  if (/^float\b/.test(type)) return Schema.primitive('float32', { optional: true });
  if (/^(double|real)\b/.test(type)) return Schema.primitive('float64', { optional: true });
  if (/^(decimal|numeric)\b/.test(type)) return decimalSchema(decimalScale(type));
  if (/^date\b/.test(type)) {
    return Schema.primitive('int32', { name: 'io.debezium.time.Date', optional });
  }
  if (/^time\b/.test(type)) {
    return Schema.primitive('int64', { name: 'io.debezium.time.MicroTime', optional: true });
  }
  if (/^(timestamp|datetime)\b/.test(type)) {
    return Schema.primitive('int64', { name: 'io.debezium.time.MicroTimestamp', optional });
  }
  if (/^(binary|varbinary|tinyblob|blob|mediumblob|longblob|bit)\b/.test(type)) {
    return Schema.primitive('bytes', { optional: true });
  }
  if (/^json\b/.test(type)) {
    return Schema.primitive('string', { name: 'io.debezium.data.Json', optional: true });
  }
  if (/^year\b/.test(type)) return Schema.primitive('int32', { optional: true });
  return Schema.primitive('string', { optional: true });
}

function decimalSchema(scale: number): Schema {
  return Schema.primitive('bytes', {
    name: 'org.apache.kafka.connect.data.Decimal',
    optional: true,
    parameters: { scale: String(scale) },
  });
}

function decimalScale(columnType: string): number {
  const match = /\(\s*\d+\s*,\s*(\d+)\s*\)/.exec(columnType);
  return match === null ? 0 : Number(match[1]);
}

function binlogColumnMetadata(table: BinlogTable, column: ColumnSchema) {
  const dataCollection = `${table.database}.${table.name}`;
  const schemaColumn = table.schemaTable?.columns.find((entry) => entry.name === column.COLUMN_NAME);
  const typeName = mysqlDataTypeName(column.COLUMN_TYPE);
  const nativeType = schemaColumn?.nativeType ??
    table.nativeTypes?.[table.columns.indexOf(column)] ??
    mysqlNativeType(typeName);
  const defaultValueExpression = schemaColumn?.defaultValueExpression ?? null;
  const comment = schemaColumn?.comment ?? column.COLUMN_COMMENT ?? null;
  return Object.freeze({
    name: column.COLUMN_NAME,
    dataCollection,
    jdbcType: schemaColumn?.jdbcType ?? mysqlJdbcType(typeName),
    nativeType,
    typeName,
    typeExpression: schemaColumn?.typeExpression ?? column.COLUMN_TYPE,
    length: typeName === 'tinyint' ? mysqlColumnLength(column.COLUMN_TYPE) :
      schemaColumn?.length ?? mysqlColumnLength(column.COLUMN_TYPE),
    scale: schemaColumn?.scale ?? mysqlColumnScale(column.COLUMN_TYPE),
    optional: schemaColumn?.optional ?? true,
    hasDefaultValue: defaultValueExpression !== null,
    defaultValue: defaultValueExpression,
    charsetName: schemaColumn?.charsetName ?? column.CHARACTER_SET_NAME ?? null,
    comment,
  });
}

function mysqlDataTypeName(typeExpression: string): string {
  return /^\s*([a-z]+)/i.exec(typeExpression)?.[1]?.toLowerCase() ?? typeExpression.toLowerCase();
}

function mysqlNativeType(typeName: string): number {
  switch (typeName) {
    case 'decimal': return 246;
    case 'tinyint': return 1;
    case 'smallint': return 2;
    case 'mediumint':
    case 'int24': return 9;
    case 'int':
    case 'integer': return 3;
    case 'bigint': return 8;
    case 'float': return 4;
    case 'double':
    case 'real': return 5;
    case 'timestamp': return 17;
    case 'date': return 10;
    case 'time': return 19;
    case 'datetime': return 18;
    case 'year': return 13;
    case 'bit': return 16;
    case 'json': return 245;
    case 'enum': return 247;
    case 'set': return 248;
    case 'tinyblob': return 249;
    case 'mediumblob': return 250;
    case 'longblob': return 251;
    case 'blob': return 252;
    case 'varbinary': return 15;
    case 'binary': return 254;
    case 'tinytext': return 249;
    case 'mediumtext': return 250;
    case 'longtext': return 251;
    case 'text': return 252;
    case 'varchar': return 15;
    case 'char': return 254;
    case 'geometry':
    case 'point':
    case 'linestring':
    case 'polygon':
    case 'multipoint':
    case 'multilinestring':
    case 'multipolygon':
    case 'geometrycollection': return 255;
    default: return -1;
  }
}

function mysqlColumnLength(typeExpression: string): number | null {
  const match = /\(\s*(\d+)/.exec(typeExpression);
  return match === null ? null : Number(match[1]);
}

function mysqlColumnScale(typeExpression: string): number | null {
  const match = /\(\s*\d+\s*,\s*(\d+)\s*\)/.exec(typeExpression);
  return match === null ? null : Number(match[1]);
}

function mapRow(
  schema: Schema,
  row: Readonly<Record<string, unknown>>,
  columns: readonly ColumnSchema[],
  table: BinlogTable,
  customConverters: CustomConverterRegistry,
  columnMappers: ColumnMappers,
): Struct {
  const struct = new Struct(schema);
  for (const column of columns) {
    const rawValue = row[column.COLUMN_NAME];
    const field = schema.field(column.COLUMN_NAME);
    if (field === undefined) continue;
    const metadata = binlogColumnMetadata(table, column);
    const value = convertRelationalValue(
      metadata,
      rawValue,
      field.schema,
      customConverters,
      columnMappers,
      (input, outputSchema) => convertColumnValue(input, column, outputSchema),
    );
    struct.put(column.COLUMN_NAME, value);
  }
  return struct.validate();
}

function convertColumnValue(value: unknown, column: ColumnSchema, schema: Schema): unknown {
  const type = column.COLUMN_TYPE.toLowerCase();
  if (/^(date|datetime|timestamp)\b/.test(type) && typeof value === 'string' &&
    /^\d{4}-(?:00-\d{2}|\d{2}-00)(?:$|[ T])/.test(value)) {
    return schema.optional ? null : /^date\b/.test(type) ? 0 : 0n;
  }
  if (schema.type === 'boolean') {
    if (value === true || value === 1 || value === 1n || value === '1') return true;
    if (value === false || value === 0 || value === 0n || value === '0') return false;
    throw new ConnectDataError('Boolean binlog value for ' + column.COLUMN_NAME + ' was not 0 or 1');
  }
  if (/^date\b/.test(type)) return dateToEpochDays(value);
  if (/^time\b/.test(type)) return timeToMicros(value);
  if (/^(timestamp|datetime)\b/.test(type)) return timestampToMicros(value);
  if (schema.type === 'int8' || schema.type === 'int16' || schema.type === 'int32') {
    const number = typeof value === 'number' ? value : Number(value);
    if (!Number.isSafeInteger(number)) {
      throw new ConnectDataError('Integer binlog value for ' + column.COLUMN_NAME + ' is not exact');
    }
    return number;
  }
  if (schema.type === 'int64') {
    if (typeof value === 'bigint') return value;
    if (typeof value === 'number') {
      if (!Number.isSafeInteger(value)) throw new ConnectDataError('BIGINT binlog value is not exact');
      return BigInt(value);
    }
    if (typeof value === 'string' && /^[-+]?\d+$/.test(value)) return BigInt(value);
    throw new ConnectDataError('BIGINT binlog value for ' + column.COLUMN_NAME + ' is invalid');
  }
  if (schema.type === 'float32' || schema.type === 'float64') {
    const number = typeof value === 'number' ? value : Number(value);
    if (!Number.isFinite(number)) throw new ConnectDataError('Floating-point binlog value is invalid');
    return number;
  }
  if (schema.type === 'bytes') {
    if (decimalSchemaName(schema)) {
      const decimalValue = Buffer.isBuffer(value) || value instanceof Uint8Array
        ? Buffer.from(value).toString('utf8')
        : String(value);
      return decimalBytesFromValue(decimalValue, Number(schema.parameters.scale ?? 0));
    }
    if (Buffer.isBuffer(value) || value instanceof Uint8Array) return Buffer.from(value);
    throw new ConnectDataError('Binary binlog value for ' + column.COLUMN_NAME + ' is not bytes');
  }
  if (schema.name === 'io.debezium.data.Json') {
    return typeof value === 'string' ? value : JSON.stringify(value);
  }
  if (typeof value === 'string') return value;
  return String(value);
}

function decimalSchemaName(schema: Schema): boolean {
  return schema.name === 'org.apache.kafka.connect.data.Decimal';
}

function decimalBytesFromValue(input: string, scale: number): Buffer {
  const match = /^([+-]?)(\d+)(?:\.(\d*))?$/.exec(input.trim());
  if (match === null) throw new ConnectDataError('Invalid exact decimal value ' + input);
  const sign = match[1] === '-' ? -1n : 1n;
  const fraction = match[3] ?? '';
  if (fraction.length > scale && /[1-9]/.test(fraction.slice(scale))) {
    throw new ConnectDataError('Decimal value has more fractional digits than its schema scale');
  }
  const digits = match[2] + fraction.slice(0, scale).padEnd(scale, '0');
  return signedIntegerBytes(sign * BigInt(digits));
}

function signedIntegerBytes(value: bigint): Buffer {
  if (value === 0n) return Buffer.from([0]);
  let length = 1;
  if (value > 0n) {
    while (value >= (1n << BigInt(length * 8 - 1))) length++;
  } else {
    while (value < -(1n << BigInt(length * 8 - 1))) length++;
  }
  let encoded = value < 0n ? (1n << BigInt(length * 8)) + value : value;
  const output = Buffer.alloc(length);
  for (let index = length - 1; index >= 0; index--) {
    output[index] = Number(encoded & 0xffn);
    encoded >>= 8n;
  }
  return output;
}

function dateToEpochDays(value: unknown): number {
  if (value instanceof Date) {
    return Math.floor(Date.UTC(value.getUTCFullYear(), value.getUTCMonth(), value.getUTCDate()) / 86_400_000);
  }
  if (typeof value !== 'string' || !/^\d{4}-\d{2}-\d{2}$/.test(value)) {
    throw new ConnectDataError('Invalid MySQL DATE value');
  }
  const milliseconds = Date.parse(value + 'T00:00:00.000Z');
  if (!Number.isFinite(milliseconds)) throw new ConnectDataError('Invalid MySQL DATE value');
  return Math.floor(milliseconds / 86_400_000);
}

function timeToMicros(value: unknown): bigint {
  if (value instanceof Date) {
    return BigInt(value.getUTCHours() * 3_600_000_000 + value.getUTCMinutes() * 60_000_000 +
      value.getUTCSeconds() * 1_000_000 + value.getUTCMilliseconds() * 1_000);
  }
  if (typeof value !== 'string') throw new ConnectDataError('Invalid MySQL TIME value');
  const match = /^(-)?(\d{1,3}):([0-5]\d):([0-5]\d)(?:\.(\d{1,6}))?$/.exec(value);
  if (match === null) throw new ConnectDataError('Invalid MySQL TIME value ' + value);
  const micros = BigInt(match[2]!) * 3_600_000_000n + BigInt(match[3]!) * 60_000_000n +
    BigInt(match[4]!) * 1_000_000n + BigInt((match[5] ?? '').padEnd(6, '0'));
  return match[1] === '-' ? -micros : micros;
}

function timestampToMicros(value: unknown): bigint {
  if (value instanceof Date) return BigInt(value.getTime()) * 1_000n;
  if (typeof value !== 'string') throw new ConnectDataError('Invalid MySQL timestamp value');
  const normalized = value.includes('T') ? value : value.replace(' ', 'T');
  const fractional = /\.(\d{1,6})/.exec(normalized)?.[1] ?? '';
  const milliseconds = Date.parse(normalized.replace(/\.\d{1,6}/, '') + 'Z');
  if (!Number.isFinite(milliseconds)) throw new ConnectDataError('Invalid MySQL timestamp value ' + value);
  return BigInt(milliseconds) * 1_000n + BigInt(fractional.padEnd(6, '0'));
}

function tableKey(database: string, table: string): string {
  return database + '\u0000' + table;
}

function isRetryableBinlogConnectionError(error: unknown): boolean {
  const codes = new Set([
    'ECONNABORTED', 'ECONNREFUSED', 'ECONNRESET', 'EHOSTUNREACH', 'ENETUNREACH', 'EPIPE', 'ETIMEDOUT',
    'PROTOCOL_CONNECTION_LOST', 'PROTOCOL_ENQUEUE_AFTER_FATAL_ERROR', 'ER_SERVER_SHUTDOWN', 'ER_CONNECTION_KILLED',
  ]);
  const seen = new Set<Error>();
  let current = error;
  while (current instanceof Error && !seen.has(current)) {
    seen.add(current);
    if ('code' in current && typeof current.code === 'string' && codes.has(current.code)) return true;
    current = current.cause;
  }
  return false;
}

function asError(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error));
}
