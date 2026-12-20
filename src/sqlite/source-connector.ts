import { createHash } from 'node:crypto';
import { accessSync, constants as fsConstants, statSync } from 'node:fs';
import { DatabaseSync } from 'node:sqlite';
import { ConnectDataError } from '../connect/data.js';
import { acquireFileLock, releaseFileLock, type FileLockHandle } from '../core/file-lock.js';
import { canonicalizeStoragePath } from '../core/file-system.js';
import type {
  ConnectorConfig,
  SourceConnector,
  SourceConnectorContext,
  ConnectorConfigError,
  SourceOffset,
  SourcePartition,
  SourceTask,
  SourceTaskContext,
} from '../connect/connector.js';
import type { SourceOffsetStore } from '../connect/offset-store.js';
import { SourceRecord } from '../connect/record.js';
import type { SqliteColumn, SqliteTable } from './records.js';
import { SqliteRecordBuilder, sqliteQuoteIdentifier } from './records.js';
import { normalizeSqliteOptions, type NormalizedSqliteConnectorOptions, type SqliteConnectorOptions } from './config.js';

export type SqliteConnectorLogger = (entry: { readonly level: 'warn' | 'info'; readonly message: string }) => void;

const INTERNAL_LOG_TABLE = '_debezium_cdc_log';
const CAPTURE_STATE_TABLE = '_debezium_cdc_capture_state';
const TRIGGER_PREFIX = '__debezium_cdc_';

export class SqliteSourceConnector implements SourceConnector {
  readonly options: NormalizedSqliteConnectorOptions;
  private task: SqliteSourceTask | null = null;
  private started = false;

  constructor(options: SqliteConnectorOptions, private readonly logger?: SqliteConnectorLogger) {
    this.options = normalizeSqliteOptions({
      ...options,
      ...(options.onWarning === undefined && logger === undefined
        ? {}
        : { onWarning: options.onWarning ?? ((message) => logger?.({ level: 'warn', message })) }),
    });
  }

  version(): string {
    return '0.1.0';
  }

  taskFactory(): { create(): SourceTask } {
    return {
      create: () => {
        if (this.task !== null) throw new ConnectDataError('SQLite source connector creates one task');
        this.task = new SqliteSourceTask(this.options, this.logger);
        return this.task;
      },
    };
  }

  start(_config: ConnectorConfig, _context: SourceConnectorContext): void {
    if (this.started) throw new ConnectDataError('SQLite source connector can only start once');
    this.started = true;
  }

  taskConfigs(maxTasks: number): readonly ConnectorConfig[] {
    if (!Number.isSafeInteger(maxTasks) || maxTasks < 1) {
      throw new ConnectDataError('maxTasks must be a positive safe integer');
    }
    if (maxTasks > 1) {
      throw new ConnectDataError('SQLite source connector supports one task because SQLite allows one writer');
    }
    return Object.freeze([Object.freeze({})]);
  }

  validate(_config: ConnectorConfig): readonly ConnectorConfigError[] {
    const path = this.options.databaseFilePath;
    try {
      if (!statSync(path).isFile()) {
        return Object.freeze([{
          name: 'database.file.path',
          value: path,
          message: 'SQLite database path must point to an existing file',
        }]);
      }
      accessSync(path, fsConstants.R_OK | fsConstants.W_OK);
      const database = new DatabaseSync(path, { readOnly: true });
      try {
        database.prepare('PRAGMA schema_version').get();
      } finally {
        database.close();
      }
      return Object.freeze([]);
    } catch (error) {
      return Object.freeze([{
        name: 'database.file.path',
        value: path,
        message: 'SQLite database file is not accessible: ' + (error instanceof Error ? error.message : String(error)),
      }]);
    }
  }

  async stop(): Promise<void> {
    await this.task?.stop();
  }
}

class SqliteSourceTask implements SourceTask {
  private readonly partition: SourcePartition;
  private readonly queue = new SqliteRecordQueue();
  private readonly shutdown = new AbortController();
  private readonly recordBuilder: SqliteRecordBuilder;
  private readonly captureKey: string;
  private readonly captureSuffix: string;
  private logTable: string;
  private captureLock: { path: string; handle: FileLockHandle } | undefined;
  private database: DatabaseSync | null = null;
  private signal: AbortSignal | null = null;
  private runOperation: Promise<void> | null = null;
  private readonly tables = new Map<string, SqliteTable>();
  private readonly knownTables = new Map<string, SqliteTable>();
  private readonly pendingTableSwaps: PendingTableSwap[] = [];
  private schemaVersion = -1;
  private lastEmittedChangeId = 0n;
  private lastCommittedChangeId: bigint | null = null;
  private sourceOffsets: SourceOffsetStore | undefined;
  private started = false;
  private finished = false;

  constructor(
    private readonly options: NormalizedSqliteConnectorOptions,
    private readonly logger?: SqliteConnectorLogger,
  ) {
    this.partition = Object.freeze({
      server: options.topicPrefix,
      ...(options.captureId === null ? {} : { capture: options.captureId }),
    });
    this.captureKey = createHash('sha256').update(JSON.stringify(this.partition)).digest('hex');
    this.captureSuffix = this.captureKey.slice(0, 24);
    this.logTable = INTERNAL_LOG_TABLE + '_' + this.captureSuffix;
    this.recordBuilder = new SqliteRecordBuilder(options, this.partition);
  }

  async start(_config: ConnectorConfig, context: SourceTaskContext): Promise<void> {
    if (this.started) throw new ConnectDataError('SQLite source task can only start once');
    this.started = true;
    this.sourceOffsets = context.sourceOffsets;
    this.signal = AbortSignal.any([context.signal, this.shutdown.signal]);
    if (this.signal.aborted) {
      this.finish();
      return;
    }

    try {
      const databasePath = await canonicalizeStoragePath(this.options.databaseFilePath);
      const lockPath = databasePath + '.debezium-' + this.captureSuffix + '.lock';
      this.captureLock = { path: lockPath, handle: await acquireFileLock(lockPath) };
      this.database = new DatabaseSync(databasePath);
      this.database.exec('PRAGMA busy_timeout = 5000');
      this.database.exec('PRAGMA journal_mode = WAL');
      const previousOffset = await context.offsets.getOffset(this.partition);
      const offsetExists = hasOffset(previousOffset);
      this.lastCommittedChangeId = offsetExists ? offsetChangeId(previousOffset) : null;
      if (offsetExists && this.lastCommittedChangeId === null) {
        throw new ConnectDataError('The saved SQLite offset does not contain a valid change_id');
      }
      this.initializeCaptureLog(offsetExists && this.options.snapshotMode !== 'always');
      this.lastEmittedChangeId = this.lastCommittedChangeId ?? 0n;
      this.runOperation = this.run(previousOffset, this.signal).then(
        () => this.finish(),
        (error: unknown) => {
          this.finished = true;
          if (this.signal?.aborted) this.finish();
          else {
            this.queue.fail(error);
            this.closeDatabase();
          }
          throw error;
        },
      );
      void this.runOperation.catch(() => undefined);
    } catch (error) {
      this.database?.close();
      this.database = null;
      await this.releaseCaptureLock();
      throw error;
    }
  }

  poll(): Promise<readonly SourceRecord[] | null> {
    if (!this.started) throw new ConnectDataError('SQLite source task has not started');
    if (this.signal === null) throw new ConnectDataError('SQLite source task has no active signal');
    return this.queue.take(this.signal);
  }

  isFinished(): boolean {
    return this.finished;
  }

  commitRecord(record: SourceRecord): void {
    this.queue.markProcessed(record);
  }

  async commit(): Promise<void> {
    const committed = this.queue.commitActiveBatch();
    if (committed !== null) {
      this.lastCommittedChangeId = committed;
      await this.compactCommittedLog();
    }
  }

  async stop(): Promise<void> {
    this.shutdown.abort(new Error('SQLite source task stopped'));
    this.queue.abort(this.signal?.reason ?? new Error('SQLite source task stopped'));
    await this.runOperation?.catch(() => undefined);
    this.closeDatabase();
    await this.releaseCaptureLock();
    this.finished = true;
  }

  private async run(previousOffset: SourceOffset | null, signal: AbortSignal): Promise<void> {
    const offsetExists = hasOffset(previousOffset);
    const { tables: initialTables } = this.reconcileCaptureTriggers(
      offsetExists && this.options.snapshotMode !== 'always',
    );
    this.replaceTables(initialTables);
    this.replaceKnownTables(initialTables);
    this.schemaVersion = this.readSchemaVersion();
    const incompleteSnapshot = isIncompleteSnapshot(previousOffset);
    if (incompleteSnapshot && this.options.snapshotMode === 'no_data') {
      throw new ConnectDataError('The saved SQLite offset has an incomplete snapshot; enable snapshotMode to resume it');
    }
    const shouldSnapshot = this.options.snapshotMode === 'always' ||
      (this.options.snapshotMode !== 'no_data' && (!offsetExists || incompleteSnapshot));
    if (shouldSnapshot) {
      await this.runSnapshot(signal);
      if (this.options.snapshotMode === 'initial_only') return;
    } else if (this.options.snapshotMode === 'initial_only') {
      return;
    } else if (!offsetExists) {
      this.lastEmittedChangeId = this.latestChangeId();
    }
    await this.runStreaming(signal);
  }

  private async runSnapshot(signal: AbortSignal): Promise<void> {
    const database = this.requireDatabase();
    this.throwIfAborted(signal);
    database.exec('BEGIN');
    let transactionOpen = true;
    try {
      // This read establishes the WAL snapshot before any schema or row reads.
      const changeId = this.latestChangeId();
      const tables = this.readCapturedTables();
      const snapshotSchemaVersion = this.readSchemaVersion();
      const rowCounts = tables.map((table) => this.countTableRows(table));
      const totalRows = rowCounts.reduce((sum, count) => sum + count, 0n);
      const timestamp = Date.now();
      const schemaRecords = tables.map((table, index) => this.recordBuilder.schemaChange(
        table,
        'CREATE',
        changeId,
        totalRows === 0n && index === tables.length - 1 ? 'last' : 'true',
        timestamp,
        offsetFor(changeId, totalRows === 0n && index === tables.length - 1 ? 'last' : 'true'),
      ));
      if (schemaRecords.length > 0) await this.push(schemaRecords, signal);

      let batch: SourceRecord[] = [];
      let lastValidRow: {
        readonly table: SqliteTable;
        readonly value: Readonly<Record<string, unknown>>;
        readonly records: readonly SourceRecord[];
      } | null = null;
      for (let tableIndex = 0; tableIndex < tables.length; tableIndex++) {
        const table = tables[tableIndex]!;
        const iterator = database.prepare('SELECT * FROM ' + sqliteQuoteIdentifier(table.name));
        iterator.setReadBigInts(true);
        for (const rawRow of iterator.iterate()) {
          this.throwIfAborted(signal);
          const sourceRecords = this.recordBuilder.change(
            table,
            'r',
            null,
            rawRow,
            changeId,
            'true',
            timestamp,
            offsetFor(changeId, 'true'),
          );
          if (sourceRecords !== null) {
            if (lastValidRow !== null) batch.push(...lastValidRow.records);
            lastValidRow = { table, value: rawRow, records: sourceRecords };
          }
          if (batch.length >= this.options.cdcLogBatchSize) {
            await this.push(batch, signal);
            batch = [];
          }
        }
      }
      if (lastValidRow !== null) {
        const finalRecords = this.recordBuilder.change(
          lastValidRow.table,
          'r',
          null,
          lastValidRow.value,
          changeId,
          'last',
          timestamp,
          offsetFor(changeId, 'last'),
        );
        if (finalRecords !== null) batch.push(...finalRecords);
      } else if (totalRows > 0n && tables.length > 0) {
        // Conversion can skip every row. Persist a completion marker so restart does not repeat the snapshot.
        const finalTable = tables[tables.length - 1]!;
        batch.push(this.recordBuilder.schemaChange(
          finalTable,
          'CREATE',
          changeId,
          'last',
          timestamp,
          offsetFor(changeId, 'last'),
        ));
      }
      if (batch.length > 0) await this.push(batch, signal);
      this.throwIfAborted(signal);
      database.exec('COMMIT');
      transactionOpen = false;
      this.lastEmittedChangeId = changeId;
      this.replaceTables(tables);
      this.replaceKnownTables(tables);
      this.schemaVersion = snapshotSchemaVersion;
      this.log('info', 'SQLite snapshot completed for ' + tables.length + ' captured tables');
    } catch (error) {
      if (transactionOpen) database.exec('ROLLBACK');
      throw error;
    }
  }

  private async runStreaming(signal: AbortSignal): Promise<void> {
    const database = this.requireDatabase();
    while (!signal.aborted) {
      await this.refreshSchema(signal);
      const rows = database.prepare(
        'SELECT change_id, table_name, operation, old_row_data, new_row_data, committed_at ' +
        'FROM ' + sqliteQuoteIdentifier(this.logTable) +
        ' WHERE change_id > ? ORDER BY change_id LIMIT ?',
      );
      rows.setReadBigInts(true);
      const changes = rows.all(this.lastEmittedChangeId, this.options.cdcLogBatchSize);
      if (changes.length === 0) {
        await wait(this.options.pollIntervalMs, signal);
        continue;
      }
      let batch: SourceRecord[] = [];
      for (const change of changes) {
        this.throwIfAborted(signal);
        const changeId = requiredBigInt(change.change_id, 'change_id');
        this.applyPendingTableSwaps(changeId);
        const tableName = requiredString(change.table_name, 'table_name');
        const table = this.tables.get(tableName);
        const operation = change.operation;
        if (table !== undefined && (operation === 'c' || operation === 'u' || operation === 'd')) {
          const oldRow = parseStoredRow(change.old_row_data);
          const newRow = parseStoredRow(change.new_row_data);
          const timestamp = sqliteTimestamp(change.committed_at);
          const records = this.recordBuilder.change(
            table,
            operation,
            oldRow,
            newRow,
            changeId,
            'false',
            timestamp,
            offsetFor(changeId, 'false'),
          );
          if (records !== null) batch.push(...records);
        }
        this.lastEmittedChangeId = changeId;
        if (batch.length >= this.options.cdcLogBatchSize) {
          await this.push(batch, signal);
          batch = [];
        }
      }
      if (batch.length > 0) await this.push(batch, signal);
    }
  }

  private async refreshSchema(signal: AbortSignal): Promise<void> {
    const observedVersion = this.readSchemaVersion();
    if (observedVersion === this.schemaVersion) return;
    const previous = new Map(this.knownTables);
    const { tables: current, boundary } = this.reconcileCaptureTriggers(false, true);
    const currentByName = new Map(current.map((table) => [table.name, table]));
    const changes: { readonly type: 'CREATE' | 'ALTER' | 'DROP'; readonly table: SqliteTable | null; readonly name: string }[] = [];
    for (const [name, oldTable] of previous) {
      const newTable = currentByName.get(name);
      if (newTable === undefined) changes.push({ type: 'DROP', table: null, name });
      else if (oldTable.signature !== newTable.signature) changes.push({ type: 'ALTER', table: newTable, name });
    }
    for (const table of current) {
      if (!previous.has(table.name)) changes.push({ type: 'CREATE', table, name: table.name });
    }

    const nextTables = new Map(this.tables);
    for (const table of current) {
      const activeTable = this.tables.get(table.name);
      if (activeTable === undefined) {
        nextTables.set(table.name, table);
      } else if (activeTable.signature !== table.signature) {
        this.enqueueTableSwap(boundary, table.name, table);
      }
    }
    for (const oldTable of this.tables.values()) {
      if (!currentByName.has(oldTable.name)) {
        this.enqueueTableSwap(boundary, oldTable.name, null);
      }
    }
    this.replaceTables([...nextTables.values()]);
    this.replaceKnownTables(current);
    this.schemaVersion = this.readSchemaVersion();
    if (changes.length === 0) return;
    const changeId = this.lastEmittedChangeId;
    const sourceOffset = offsetFor(changeId, 'false');
    for (const change of changes) {
      this.throwIfAborted(signal);
      if (change.type === 'DROP') {
        this.recordBuilder.invalidateTable(change.name);
        await this.push([this.recordBuilder.dropSchemaChange(
          change.name,
          changeId,
          Date.now(),
          sourceOffset,
        )], signal);
      } else {
        await this.push([this.recordBuilder.schemaChange(
          change.table!,
          change.type,
          changeId,
          'false',
          Date.now(),
          sourceOffset,
        )], signal);
        this.recordBuilder.invalidateTable(change.name);
      }
    }
    this.log('info', 'SQLite schema changed; reconciled ' + changes.length + ' captured tables');
  }

  private readCapturedTables(): readonly SqliteTable[] {
    const database = this.requireDatabase();
    const rows = database.prepare(
      "SELECT name, sql FROM sqlite_master WHERE type = 'table' AND name NOT GLOB 'sqlite_*' " +
      "AND name NOT GLOB '_debezium_*' AND sql IS NOT NULL ORDER BY name",
    ).all();
    const tables: SqliteTable[] = [];
    for (const row of rows) {
      const name = row.name;
      if (typeof name !== 'string' || !matchesTable(this.options, name)) continue;
      const createSql = typeof row.sql === 'string' ? row.sql.trimStart().toUpperCase() : '';
      if (createSql.startsWith('CREATE VIRTUAL TABLE')) continue;
      const columns = database.prepare('PRAGMA table_xinfo(' + sqliteQuoteIdentifier(name) + ')').all()
        .map((column): SqliteColumn => {
          const columnName = column.name;
          if (typeof columnName !== 'string') throw new ConnectDataError('SQLite catalog returned a column without a name');
          return Object.freeze({
            name: columnName,
            declaredType: typeof column.type === 'string' ? column.type : '',
            notNull: column.notnull === 1 || column.notnull === 1n,
            defaultExpression: typeof column.dflt_value === 'string' ? column.dflt_value : null,
            primaryKeyOrder: typeof column.pk === 'number' ? column.pk : Number(column.pk ?? 0),
            hidden: typeof column.hidden === 'number' ? column.hidden : Number(column.hidden ?? 0),
          });
        });
      const primaryKeyColumnNames = columns
        .filter((column) => column.primaryKeyOrder > 0)
        .sort((left, right) => left.primaryKeyOrder - right.primaryKeyOrder)
        .map((column) => column.name);
      const signature = JSON.stringify(columns.map((column) => [
        column.name,
        column.declaredType,
        column.notNull,
        column.defaultExpression,
        column.primaryKeyOrder,
        column.hidden,
      ]));
      tables.push(Object.freeze({
        name,
        columns: Object.freeze(columns),
        primaryKeyColumnNames: Object.freeze(primaryKeyColumnNames),
        signature,
      }));
    }
    return Object.freeze(tables);
  }

  private initializeCaptureLog(resuming: boolean): void {
    const database = this.requireDatabase();
    database.exec('BEGIN IMMEDIATE');
    try {
      database.exec(
        'CREATE TABLE IF NOT EXISTS ' + sqliteQuoteIdentifier(CAPTURE_STATE_TABLE) +
        ' (capture_key TEXT PRIMARY KEY, log_table TEXT NOT NULL UNIQUE, schema_signature TEXT)',
      );
      const state = database.prepare(
        'SELECT log_table FROM ' + sqliteQuoteIdentifier(CAPTURE_STATE_TABLE) + ' WHERE capture_key = ?',
      ).get(this.captureKey);
      const tableExists = (name: string) => database.prepare(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
      ).get(name) !== undefined;
      if (state !== undefined) {
        if (state.log_table !== this.logTable && state.log_table !== INTERNAL_LOG_TABLE) {
          throw new ConnectDataError('SQLite capture state contains an unexpected log table');
        }
        this.logTable = state.log_table as string;
        if (!tableExists(this.logTable)) throw new ConnectDataError('SQLite capture log is missing');
      } else {
        if (resuming) {
          if (!this.options.adoptLegacyLog || !tableExists(INTERNAL_LOG_TABLE)) {
            throw new ConnectDataError(
              'SQLite capture state is missing. Use snapshotMode=always for a fresh snapshot, ' +
              'or enable adoptLegacyLog to resume the old shared log',
            );
          }
          const owner = database.prepare(
            'SELECT capture_key FROM ' + sqliteQuoteIdentifier(CAPTURE_STATE_TABLE) + ' WHERE log_table = ?',
          ).get(INTERNAL_LOG_TABLE);
          if (owner !== undefined) throw new ConnectDataError('The legacy SQLite log already belongs to another capture');
          this.logTable = INTERNAL_LOG_TABLE;
        }
        database.prepare(
          'INSERT INTO ' + sqliteQuoteIdentifier(CAPTURE_STATE_TABLE) + ' (capture_key, log_table) VALUES (?, ?)',
        ).run(this.captureKey, this.logTable);
        this.createLogTable();
      }
      database.exec('COMMIT');
    } catch (error) {
      database.exec('ROLLBACK');
      throw error;
    }
  }

  private createLogTable(): void {
    this.requireDatabase().exec(
      'CREATE TABLE IF NOT EXISTS ' + sqliteQuoteIdentifier(this.logTable) + ' (' +
      'change_id INTEGER PRIMARY KEY AUTOINCREMENT, ' +
      'table_name TEXT NOT NULL, ' +
      'operation TEXT NOT NULL, ' +
      'old_row_data TEXT, ' +
      'new_row_data TEXT, ' +
      'committed_at INTEGER NOT NULL)',
    );
    this.requireDatabase().prepare('SELECT json_object(?, ?) AS json').get('ok', 1);
  }

  private reconcileCaptureTriggers(
    resuming = false,
    live = false,
  ): { readonly tables: readonly SqliteTable[]; readonly boundary: bigint } {
    const database = this.requireDatabase();
    database.exec('BEGIN IMMEDIATE');
    let transactionOpen = true;
    try {
      const boundary = this.latestChangeId();
      const tables = this.readCapturedTables();
      const signature = JSON.stringify({
        tables: tables.map(({ name, signature }) => [name, signature]),
        includedColumns: this.options.columnInclude?.map(String) ?? null,
        excludedColumns: this.options.columnExclude?.map(String) ?? null,
      });
      const state = database.prepare(
        'SELECT schema_signature FROM ' + sqliteQuoteIdentifier(CAPTURE_STATE_TABLE) + ' WHERE capture_key = ?',
      ).get(this.captureKey);
      if (resuming && state?.schema_signature !== signature &&
        !(state?.schema_signature === null && this.logTable === INTERNAL_LOG_TABLE && this.options.adoptLegacyLog)) {
        throw new ConnectDataError(
          'SQLite capture schema changed while stopped. Use snapshotMode=always to establish a new snapshot',
        );
      }
      if (live) {
        const changed = tables.some(table => this.knownTables.get(table.name)?.signature !== table.signature) ||
          [...this.knownTables.keys()].some(name => !tables.some(table => table.name === name));
        const newTable = tables.some(table => !this.knownTables.has(table.name));
        if (newTable || (changed && boundary > this.lastEmittedChangeId)) {
          throw new ConnectDataError(
            'SQLite capture schema changed before its changes could be captured. ' +
            'Restart with snapshotMode=always to establish a new snapshot',
          );
        }
      }
      database.prepare(
        'UPDATE ' + sqliteQuoteIdentifier(CAPTURE_STATE_TABLE) + ' SET schema_signature = ? WHERE capture_key = ?',
      ).run(signature, this.captureKey);
      const existing = new Map<string, string>();
      for (const trigger of database.prepare(
        "SELECT name, sql FROM sqlite_master WHERE type = 'trigger' AND sql IS NOT NULL",
      ).all()) {
        if (typeof trigger.name === 'string' && typeof trigger.sql === 'string') {
          if (trigger.name.startsWith(TRIGGER_PREFIX + this.captureSuffix + '_')) {
            existing.set(trigger.name, trigger.sql);
          } else if (this.logTable === INTERNAL_LOG_TABLE && /^__debezium_cdc_[0-9a-f]{24}_(ai|au|ad)$/.test(trigger.name)) {
            database.exec('DROP TRIGGER ' + sqliteQuoteIdentifier(trigger.name));
          }
        }
      }

      const expected = new Set<string>();
      for (const table of tables) {
        const desired = this.tableTriggers(table);
        for (const trigger of desired) expected.add(trigger.name);
        const installed = desired.map((trigger) => existing.get(trigger.name)).filter((sql) => sql !== undefined);
        if (installed.length === desired.length && sameSqlList(installed, desired.map((trigger) => trigger.sql))) continue;
        for (const trigger of desired) {
          database.exec('DROP TRIGGER IF EXISTS ' + sqliteQuoteIdentifier(trigger.name));
        }
        for (const trigger of desired) database.exec(trigger.sql);
      }
      for (const triggerName of existing.keys()) {
        if (!expected.has(triggerName)) database.exec('DROP TRIGGER IF EXISTS ' + sqliteQuoteIdentifier(triggerName));
      }
      database.exec('COMMIT');
      transactionOpen = false;
      return Object.freeze({ tables, boundary });
    } catch (error) {
      if (transactionOpen) database.exec('ROLLBACK');
      throw error;
    }
  }

  private tableTriggers(table: SqliteTable): readonly { readonly name: string; readonly sql: string }[] {
    const tableId = sqliteQuoteIdentifier(table.name);
    const triggerBase = TRIGGER_PREFIX + this.captureSuffix + '_' + createHash('sha256').update(table.name).digest('hex').slice(0, 24);
    const committedAt = "CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)";
    const fields = table.columns.map((column) => column.name);
    const oldRow = jsonObjectExpression('OLD', fields);
    const newRow = jsonObjectExpression('NEW', fields);
    const insertName = triggerBase + '_ai';
    const updateName = triggerBase + '_au';
    const deleteName = triggerBase + '_ad';
    const insertId = sqliteQuoteIdentifier(insertName);
    const updateId = sqliteQuoteIdentifier(updateName);
    const deleteId = sqliteQuoteIdentifier(deleteName);
    const logTable = sqliteQuoteIdentifier(this.logTable);
    return Object.freeze([
      Object.freeze({ name: insertName, sql: 'CREATE TRIGGER ' + insertId + ' AFTER INSERT ON ' + tableId + ' BEGIN ' +
        'INSERT INTO ' + logTable + ' (table_name, operation, old_row_data, new_row_data, committed_at) VALUES (' +
        quoteSqlLiteral(table.name) + ", 'c', NULL, " + newRow + ', ' + committedAt + '); END' }),
      Object.freeze({ name: updateName, sql: 'CREATE TRIGGER ' + updateId + ' AFTER UPDATE ON ' + tableId + ' BEGIN ' +
        'INSERT INTO ' + logTable + ' (table_name, operation, old_row_data, new_row_data, committed_at) VALUES (' +
        quoteSqlLiteral(table.name) + ", 'u', " + oldRow + ', ' + newRow + ', ' + committedAt + '); END' }),
      Object.freeze({ name: deleteName, sql: 'CREATE TRIGGER ' + deleteId + ' AFTER DELETE ON ' + tableId + ' BEGIN ' +
        'INSERT INTO ' + logTable + ' (table_name, operation, old_row_data, new_row_data, committed_at) VALUES (' +
        quoteSqlLiteral(table.name) + ", 'd', " + oldRow + ', NULL, ' + committedAt + '); END' }),
    ]);
  }

  private applyPendingTableSwaps(changeId: bigint): void {
    for (let index = 0; index < this.pendingTableSwaps.length;) {
      const swap = this.pendingTableSwaps[index]!;
      if (changeId <= swap.boundary) {
        index++;
        continue;
      }
      if (swap.table === null) this.tables.delete(swap.name);
      else this.tables.set(swap.name, swap.table);
      this.recordBuilder.invalidateTable(swap.name);
      this.pendingTableSwaps.splice(index, 1);
    }
  }

  private enqueueTableSwap(boundary: bigint, name: string, table: SqliteTable | null): void {
    for (let index = this.pendingTableSwaps.length - 1; index >= 0; index--) {
      const pending = this.pendingTableSwaps[index]!;
      if (pending.name !== name) continue;
      if (pending.table === null && table === null) return;
      if (pending.table?.signature === table?.signature) return;
      break;
    }
    this.pendingTableSwaps.push({ boundary, name, table });
  }

  private replaceTables(tables: readonly SqliteTable[]): void {
    this.tables.clear();
    for (const table of tables) this.tables.set(table.name, table);
  }

  private replaceKnownTables(tables: readonly SqliteTable[]): void {
    this.knownTables.clear();
    for (const table of tables) this.knownTables.set(table.name, table);
  }

  private readSchemaVersion(): number {
    const result = this.requireDatabase().prepare('PRAGMA schema_version').get();
    const version = result?.schema_version;
    const parsed = typeof version === 'bigint' ? Number(version) : version;
    if (typeof parsed !== 'number' || !Number.isSafeInteger(parsed)) {
      throw new ConnectDataError('SQLite returned an invalid schema_version');
    }
    return parsed;
  }

  private latestChangeId(): bigint {
    const statement = this.requireDatabase().prepare(
      'SELECT COALESCE(MAX(change_id), 0) AS change_id FROM ' + sqliteQuoteIdentifier(this.logTable),
    );
    statement.setReadBigInts(true);
    return requiredBigInt(statement.get()?.change_id, 'change_id');
  }

  private countTableRows(table: SqliteTable): bigint {
    const statement = this.requireDatabase().prepare(
      'SELECT COUNT(*) AS row_count FROM ' + sqliteQuoteIdentifier(table.name),
    );
    statement.setReadBigInts(true);
    return requiredBigInt(statement.get()?.row_count, 'row_count');
  }

  private async compactCommittedLog(): Promise<void> {
    const committed = this.lastCommittedChangeId;
    if (committed === null) return;
    const count = this.requireDatabase().prepare(
      'SELECT COUNT(*) AS row_count FROM ' + sqliteQuoteIdentifier(this.logTable) + ' WHERE change_id <= ?',
    );
    count.setReadBigInts(true);
    const depth = requiredBigInt(count.get(committed)?.row_count, 'row_count');
    if (depth < BigInt(this.options.logCompactionThreshold) || this.sourceOffsets === undefined) return;
    // A periodic Engine may still have the acknowledged offset in memory.
    // Keep the log until its checkpoint has reached the backing store.
    await this.sourceOffsets.flush?.();
    this.requireDatabase().prepare(
      'DELETE FROM ' + sqliteQuoteIdentifier(this.logTable) + ' WHERE change_id <= ?',
    ).run(committed);
  }

  private async push(records: readonly SourceRecord[], signal: AbortSignal): Promise<void> {
    if (records.length === 0) return;
    if (await this.queue.push(records, signal)) return;
    this.throwIfAborted(signal);
    throw new ConnectDataError('SQLite source record queue stopped before the batch was committed');
  }

  private requireDatabase(): DatabaseSync {
    if (this.database === null) throw new ConnectDataError('SQLite source task database is not open');
    return this.database;
  }

  private throwIfAborted(signal: AbortSignal): void {
    if (signal.aborted) throw signal.reason ?? new Error('SQLite source task stopped');
  }

  private finish(): void {
    this.finished = true;
    this.queue.finish();
    this.closeDatabase();
  }

  private closeDatabase(): void {
    if (this.database === null) return;
    this.database.close();
    this.database = null;
  }

  private async releaseCaptureLock(): Promise<void> {
    if (this.captureLock === undefined) return;
    const { path, handle } = this.captureLock;
    this.captureLock = undefined;
    await releaseFileLock(path, handle);
  }

  private log(level: 'warn' | 'info', message: string): void {
    this.logger?.({ level, message });
  }
}

interface PendingRecordBatch {
  readonly records: readonly SourceRecord[];
  readonly processed: Set<SourceRecord>;
  readonly resolve: () => void;
  readonly reject: (error: unknown) => void;
  settled: boolean;
}

interface PendingTableSwap {
  readonly boundary: bigint;
  readonly name: string;
  readonly table: SqliteTable | null;
}

class SqliteRecordQueue {
  private pending: PendingRecordBatch | null = null;
  private active: PendingRecordBatch | null = null;
  private readonly readers = new Set<() => void>();
  private readonly writers = new Set<() => void>();
  private finished = false;
  private closed = false;
  private failure: unknown | null = null;

  async push(records: readonly SourceRecord[], signal: AbortSignal): Promise<boolean> {
    while (this.pending !== null || this.active !== null) {
      if (signal.aborted || this.closed || this.failure !== null) return false;
      await this.waitForWriter(signal);
    }
    if (signal.aborted || this.closed || this.failure !== null) return false;
    let resolve!: () => void;
    let reject!: (error: unknown) => void;
    const committed = new Promise<void>((resolvePromise, rejectPromise) => {
      resolve = resolvePromise;
      reject = rejectPromise;
    });
    this.pending = { records: Object.freeze([...records]), processed: new Set(), resolve, reject, settled: false };
    this.wakeReaders();
    await committed;
    return true;
  }

  async take(signal: AbortSignal): Promise<readonly SourceRecord[] | null> {
    if (this.active !== null) throw new ConnectDataError('SQLite source task polled before committing its previous batch');
    while (this.pending === null && !this.finished && !this.closed) {
      if (this.failure !== null) throw this.failure;
      if (signal.aborted) throw signal.reason ?? new Error('SQLite source task stopped');
      await this.waitForReader(signal);
    }
    if (this.failure !== null) throw this.failure;
    if (signal.aborted) throw signal.reason ?? new Error('SQLite source task stopped');
    const batch = this.pending;
    if (batch === null) return null;
    this.pending = null;
    this.active = batch;
    this.wakeWriters();
    return batch.records;
  }

  markProcessed(record: SourceRecord): void {
    const batch = this.active;
    if (batch === null || !batch.records.includes(record)) {
      throw new ConnectDataError('SQLite source task received a commit for a record outside the active batch');
    }
    if (batch.processed.has(record)) throw new ConnectDataError('SQLite source task record was committed more than once');
    batch.processed.add(record);
  }

  commitActiveBatch(): bigint | null {
    const batch = this.active;
    if (batch === null) throw new ConnectDataError('SQLite source task has no active record batch to commit');
    if (batch.processed.size !== batch.records.length) {
      throw new ConnectDataError(
        'SQLite source task committed ' + batch.processed.size + ' of ' + batch.records.length + ' records',
      );
    }
    this.active = null;
    const lastRecord = batch.records[batch.records.length - 1];
    this.settle(batch, null);
    this.wakeWriters();
    return lastRecord === undefined ? null : offsetChangeId(lastRecord.sourceOffset);
  }

  finish(): void {
    this.finished = true;
    this.wakeReaders();
    this.wakeWriters();
  }

  fail(error: unknown): void {
    this.failure = error;
    if (this.pending !== null) {
      this.settle(this.pending, error);
      this.pending = null;
    }
    if (this.active !== null) {
      this.settle(this.active, error);
      this.active = null;
    }
    this.wakeReaders();
    this.wakeWriters();
  }

  abort(error: unknown): void {
    this.closed = true;
    this.finished = true;
    if (this.pending !== null) {
      this.settle(this.pending, error);
      this.pending = null;
    }
    if (this.active !== null) {
      this.settle(this.active, error);
      this.active = null;
    }
    this.wakeReaders();
    this.wakeWriters();
  }

  private waitForReader(signal: AbortSignal): Promise<void> {
    return this.wait(this.readers, signal, () => this.pending !== null || this.finished || this.closed || this.failure !== null);
  }

  private waitForWriter(signal: AbortSignal): Promise<void> {
    return this.wait(this.writers, signal, () => this.pending === null && this.active === null ||
      this.closed || this.failure !== null);
  }

  private wait(set: Set<() => void>, signal: AbortSignal, ready: () => boolean): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      const finish = (): void => {
        set.delete(onWake);
        signal.removeEventListener('abort', onAbort);
      };
      const onWake = (): void => {
        finish();
        resolve();
      };
      const onAbort = (): void => {
        finish();
        reject(signal.reason ?? new Error('SQLite source task stopped'));
      };
      set.add(onWake);
      signal.addEventListener('abort', onAbort, { once: true });
      if (ready()) onWake();
    });
  }

  private settle(batch: PendingRecordBatch, error: unknown | null): void {
    if (batch.settled) return;
    batch.settled = true;
    if (error === null) batch.resolve();
    else batch.reject(error);
  }

  private wakeReaders(): void {
    for (const reader of [...this.readers]) reader();
  }

  private wakeWriters(): void {
    for (const writer of [...this.writers]) writer();
  }
}

function jsonObjectExpression(alias: 'OLD' | 'NEW', columns: readonly string[]): string {
  if (columns.length === 0) return 'json_object()';
  const chunks: string[][] = [];
  for (let index = 0; index < columns.length; index += 50) {
    chunks.push(columns.slice(index, index + 50));
  }
  let expression = jsonObjectChunk(alias, chunks[0]!);
  for (const chunk of chunks.slice(1)) {
    const assignments = chunk.flatMap((column) => [
      quoteSqlLiteral(sqliteJsonPath(column)),
      jsonColumnValue(alias, column),
    ]);
    expression = 'json_set(' + expression + ', ' + assignments.join(', ') + ')';
  }
  return expression;
}

function jsonObjectChunk(alias: 'OLD' | 'NEW', columns: readonly string[]): string {
  const pairs = columns.flatMap((column) => [quoteSqlLiteral(column), jsonColumnValue(alias, column)]);
  return 'json_object(' + pairs.join(', ') + ')';
}

function jsonColumnValue(alias: 'OLD' | 'NEW', column: string): string {
  const value = alias + '.' + sqliteQuoteIdentifier(column);
  return 'CASE typeof(' + value + ') ' +
    "WHEN 'integer' THEN json(json_object('$debezium_integer', CAST(" + value + ' AS TEXT))) ' +
    "WHEN 'real' THEN json(json_object('$debezium_real', CAST(" + value + ' AS TEXT))) ' +
    "WHEN 'blob' THEN json(json_object('$debezium_blob', hex(" + value + '))) ' +
    'ELSE ' + value + ' END';
}

function sqliteJsonPath(column: string): string {
  return '$."' + column.replaceAll('\\', '\\\\').replaceAll('"', '\\"') + '"';
}

function sameSqlList(left: readonly string[], right: readonly string[]): boolean {
  if (left.length !== right.length) return false;
  return left.every((sql, index) => normalizeTriggerSql(sql) === normalizeTriggerSql(right[index]!));
}

function normalizeTriggerSql(sql: string): string {
  return sql.replace(/\s+/g, ' ').trim().replace(/;$/, '').replace(/^CREATE TRIGGER IF NOT EXISTS /i, 'CREATE TRIGGER ');
}

function parseStoredRow(value: unknown): Readonly<Record<string, unknown>> | null {
  if (value === null || value === undefined) return null;
  if (typeof value !== 'string') throw new ConnectDataError('SQLite CDC log row data must be JSON text');
  let parsed: unknown;
  try {
    parsed = JSON.parse(value) as unknown;
  } catch (error) {
    throw new ConnectDataError('SQLite CDC log contains invalid row JSON', { cause: error });
  }
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
    throw new ConnectDataError('SQLite CDC log row data must be a JSON object');
  }
  return parsed as Readonly<Record<string, unknown>>;
}

function matchesTable(options: NormalizedSqliteConnectorOptions, table: string): boolean {
  if (options.tableInclude !== null) return options.tableInclude.some((pattern) => pattern.test(table));
  if (options.tableExclude !== null) return !options.tableExclude.some((pattern) => pattern.test(table));
  return true;
}

function offsetFor(changeId: bigint, snapshot: string): SourceOffset {
  return Object.freeze({ change_id: changeId, snapshot });
}

function offsetChangeId(offset: SourceOffset | null | undefined): bigint | null {
  const value = offset?.change_id;
  if (typeof value === 'bigint' && value >= 0n) return value;
  if (typeof value === 'number' && Number.isSafeInteger(value) && value >= 0) return BigInt(value);
  if (typeof value === 'string' && /^\d+$/.test(value)) return BigInt(value);
  return null;
}

function hasOffset(offset: SourceOffset | null): boolean {
  return offset !== null && Object.keys(offset).length > 0;
}

function isIncompleteSnapshot(offset: SourceOffset | null): boolean {
  return offset?.snapshot === 'true' || offset?.snapshot === true;
}

function requiredBigInt(value: unknown, name: string): bigint {
  if (typeof value === 'bigint') return value;
  if (typeof value === 'number' && Number.isSafeInteger(value)) return BigInt(value);
  throw new ConnectDataError('SQLite returned an invalid ' + name);
}

function requiredString(value: unknown, name: string): string {
  if (typeof value !== 'string') throw new ConnectDataError('SQLite returned an invalid ' + name);
  return value;
}

function sqliteTimestamp(value: unknown): number {
  const timestamp = typeof value === 'bigint' ? Number(value) : value;
  if (typeof timestamp !== 'number' || !Number.isSafeInteger(timestamp)) return Date.now();
  return timestamp;
}

function quoteSqlLiteral(value: string): string {
  return "'" + value.replaceAll("'", "''") + "'";
}

function wait(durationMs: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted) return Promise.reject(signal.reason ?? new Error('SQLite source task stopped'));
  if (durationMs === 0) return new Promise<void>((resolve, reject) => {
    const onAbort = (): void => {
      signal.removeEventListener('abort', onAbort);
      reject(signal.reason ?? new Error('SQLite source task stopped'));
    };
    setImmediate(() => {
      signal.removeEventListener('abort', onAbort);
      if (signal.aborted) reject(signal.reason ?? new Error('SQLite source task stopped'));
      else resolve();
    });
    signal.addEventListener('abort', onAbort, { once: true });
  });
  return new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => {
      signal.removeEventListener('abort', onAbort);
      resolve();
    }, durationMs);
    const onAbort = (): void => {
      clearTimeout(timer);
      signal.removeEventListener('abort', onAbort);
      reject(signal.reason ?? new Error('SQLite source task stopped'));
    };
    signal.addEventListener('abort', onAbort, { once: true });
  });
}
