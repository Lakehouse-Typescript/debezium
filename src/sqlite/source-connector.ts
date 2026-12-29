import { createHash } from 'node:crypto';
import { accessSync, constants as fsConstants, statSync } from 'node:fs';
import { DatabaseSync } from 'node:sqlite';
import { ConnectDataError } from '../connect/data.js';
import { acquireFileLock, releaseFileLock, type FileLockHandle } from '../core/file-lock.js';
import { canonicalizeStoragePath } from '../core/file-system.js';
import { DEBEZIUM_VERSION } from '../core/version.js';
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
const SCHEMA_TABLE = '_debezium_cdc_schemas';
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
    return DEBEZIUM_VERSION;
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
  private readonly schemas = new Map<string, SqliteTable>();
  private schemaVersion = -1;
  private lastEmittedChangeId = 0n;
  private lastCommittedChangeId: bigint | null = null;
  private nextCompactionCheck = 0n;
  private snapshotOpen = false;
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
      // SQLite calls are synchronous. Retry lock acquisition asynchronously so
      // writers in this process can finish their transactions as well.
      this.database.exec('PRAGMA busy_timeout = 0');
      await retryBusy(() => this.requireDatabase().exec('PRAGMA journal_mode = WAL'), this.signal);
      const previousOffset = await context.offsets.getOffset(this.partition);
      const offsetExists = hasOffset(previousOffset);
      this.lastCommittedChangeId = offsetExists ? offsetChangeId(previousOffset) : null;
      if (offsetExists && this.lastCommittedChangeId === null) {
        throw new ConnectDataError('The saved SQLite offset does not contain a valid change_id');
      }
      await this.initializeCaptureLog(offsetExists && this.options.snapshotMode !== 'always' ? previousOffset : null, this.signal);
      // Each capture starts with an empty log. Until its first acknowledgement,
      // no_data must read every retained change, including writes made while stopped.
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
    await this.queue.commitActiveBatch(async (committed) => {
      this.lastCommittedChangeId = committed;
      // A concurrent WAL write makes it impossible to upgrade the snapshot's
      // read transaction to a writer. Retrying the DELETE would stall delivery.
      if (!this.snapshotOpen) await this.compactCommittedLog('pending');
    });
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
    const capture = await this.reconcileCaptureTriggers(offsetExists && this.options.snapshotMode !== 'always', false, signal);
    this.schemaVersion = capture.schemaVersion;
    const incompleteSnapshot = isIncompleteSnapshot(previousOffset);
    if (incompleteSnapshot && this.options.snapshotMode === 'no_data') {
      throw new ConnectDataError('The saved SQLite offset has an incomplete snapshot; enable snapshotMode to resume it');
    }
    const shouldSnapshot = this.options.snapshotMode === 'always' ||
      (this.options.snapshotMode !== 'no_data' && (!offsetExists || incompleteSnapshot));
    if (shouldSnapshot) {
      // A replacement snapshot cannot remove keys already sent to an upsert
      // sink. Retain the original boundary until streaming replays those deletes.
      const replayFrom = incompleteSnapshot && this.options.snapshotMode === 'initial'
        ? this.lastCommittedChangeId : null;
      await this.runSnapshot(signal, replayFrom);
      if (this.options.snapshotMode === 'initial_only') return;
    } else if (this.options.snapshotMode === 'initial_only') {
      return;
    }
    await this.runStreaming(signal);
  }

  private async runSnapshot(signal: AbortSignal, replayFrom: bigint | null): Promise<void> {
    const database = this.requireDatabase();
    this.throwIfAborted(signal);
    database.exec('BEGIN');
    this.snapshotOpen = true;
    try {
      // This read establishes the WAL snapshot before any schema or row reads.
      const current = await retryBusy(() => this.latestChangeId(), signal);
      const changeId = replayFrom ?? current;
      const changeToken = this.tokenAt(changeId);
      const tables = this.readCapturedTables();
      const snapshotSchemaVersion = this.readSchemaVersion();
      const hasRows = tables.some((table) =>
        database.prepare('SELECT 1 FROM ' + sqliteQuoteIdentifier(table.name) + ' LIMIT 1').get() !== undefined);
      const timestamp = Date.now();
      const schemaRecords = tables.map((table, index) => {
        const marker = !hasRows && index === tables.length - 1 ? 'last' : 'true';
        return this.recordBuilder.schemaChange(
          table, 'CREATE', changeId, marker, timestamp, offsetFor(changeId, marker, changeToken),
        );
      });
      if (schemaRecords.length > 0) {
        await this.push(schemaRecords, signal);
        // Persist the starting position before any snapshot rows reach the sink.
        await this.sourceOffsets?.flush?.();
      }

      let batch: SourceRecord[] = [];
      let lastValidRow: {
        readonly table: SqliteTable;
        readonly value: Readonly<Record<string, unknown>>;
        readonly records: readonly SourceRecord[];
      } | null = null;
      for (let tableIndex = 0; tableIndex < tables.length; tableIndex++) {
        const table = tables[tableIndex]!;
        for (const rawRow of snapshotRows(database, table)) {
          this.throwIfAborted(signal);
          const sourceRecords = this.recordBuilder.change(
            table,
            'r',
            null,
            rawRow,
            changeId,
            'true',
            timestamp,
            offsetFor(changeId, 'true', changeToken),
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
          offsetFor(changeId, 'last', changeToken),
        );
        if (finalRecords !== null) batch.push(...finalRecords);
      } else if (hasRows) {
        // Conversion can skip every row. Persist a completion marker so restart does not repeat the snapshot.
        const finalTable = tables[tables.length - 1]!;
        batch.push(this.recordBuilder.schemaChange(
          finalTable,
          'CREATE',
          changeId,
          'last',
          timestamp,
          offsetFor(changeId, 'last', changeToken),
        ));
      }
      if (batch.length > 0) await this.push(batch, signal);
      this.throwIfAborted(signal);
      database.exec('COMMIT');
      this.snapshotOpen = false;
      // push waits for the sink and offset store. Force the completion
      // marker to disk before periodic commits can buffer streaming offsets.
      if (hasRows) await this.sourceOffsets?.flush?.();
      if (schemaRecords.length > 0) await this.compactCommittedLog('flushed');
      this.lastEmittedChangeId = changeId;
      this.schemaVersion = snapshotSchemaVersion;
      this.log('info', 'SQLite snapshot completed for ' + tables.length + ' captured tables');
    } catch (error) {
      if (this.snapshotOpen) {
        rollback(database);
        this.snapshotOpen = false;
      }
      throw error;
    }
  }

  private async runStreaming(signal: AbortSignal): Promise<void> {
    const database = this.requireDatabase();
    const rows = database.prepare(
      'SELECT l.change_id, l.change_token, l.table_name, l.operation, l.old_row_data, l.new_row_data, l.committed_at, ' +
      'l.schema_id, s.signature AS schema_signature FROM ' + sqliteQuoteIdentifier(this.logTable) + ' l ' +
      'LEFT JOIN ' + sqliteQuoteIdentifier(SCHEMA_TABLE) + ' s ON s.schema_id = l.schema_id ' +
      'WHERE l.change_id > ? ORDER BY l.change_id LIMIT ?',
    );
    rows.setReadBigInts(true);
    while (!signal.aborted) {
      await this.refreshSchema(signal);
      const changes = await retryBusy(() => rows.all(this.lastEmittedChangeId, this.options.cdcLogBatchSize), signal);
      // DDL and its first insert can commit between refreshSchema and the
      // log read. Never deliver a provisional create before reconciliation.
      if (changes.some((change) => change.operation === 'pending-create')) {
        this.schemaVersion = -1;
        continue;
      }
      if (changes.length === 0) {
        await wait(this.options.pollIntervalMs, signal);
        continue;
      }
      let batch: SourceRecord[] = [];
      for (const change of changes) {
        this.throwIfAborted(signal);
        const changeId = requiredBigInt(change.change_id, 'change_id');
        const tableName = requiredString(change.table_name, 'table_name');
        const operation = requiredString(change.operation, 'operation');
        if (change.operation === 'snapshot-create' ||
            (change.schema_id === null && !matchesTable(this.options, tableName))) {
          this.lastEmittedChangeId = changeId;
          continue;
        }
        const table = this.loadTableSchema(
          requiredString(change.schema_id, 'schema_id'), tableName,
          requiredString(change.schema_signature, 'schema_signature'),
        );
        const timestamp = sqliteTimestamp(change.committed_at);
        const offset = offsetFor(changeId, 'false', requiredString(change.change_token, 'change_token'));
        if (operation === 'C' || operation === 'A') {
          this.recordBuilder.invalidateTable(table.name);
          batch.push(this.recordBuilder.schemaChange(table, operation === 'C' ? 'CREATE' : 'ALTER',
            changeId, 'false', timestamp, offset));
        } else if (operation === 'D') {
          this.recordBuilder.invalidateTable(table.name);
          batch.push(this.recordBuilder.dropSchemaChange(table.name, changeId, timestamp, offset));
        } else if (operation === 'c' || operation === 'u' || operation === 'd' || operation === 'r') {
          const records = this.recordBuilder.change(
            table, operation, parseStoredRow(change.old_row_data), parseStoredRow(change.new_row_data),
            changeId, 'false', timestamp, offset,
          );
          if (records !== null) batch.push(...records);
        } else {
          throw new ConnectDataError('SQLite CDC log contains an unknown operation: ' + operation);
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
    if (await retryBusy(() => this.readSchemaVersion(), signal) === this.schemaVersion) return;
    this.throwIfAborted(signal);
    const { tables, schemaVersion } = await this.reconcileCaptureTriggers(false, true, signal);
    this.schemaVersion = schemaVersion;
    this.log('info', 'SQLite schema reconciled for ' + tables.length + ' captured tables');
  }

  private loadTableSchema(id: string, name: string, signature: string): SqliteTable {
    const cached = this.schemas.get(id);
    if (cached !== undefined) {
      if (cached.name !== name || cached.signature !== signature) throw new ConnectDataError('SQLite schema identity mismatch');
      return cached;
    }
    const table = tableFromSignature(name, signature);
    if (schemaId(table) !== id) throw new ConnectDataError('SQLite schema identity mismatch');
    if (this.schemas.size >= 1024) this.schemas.delete(this.schemas.keys().next().value!);
    this.schemas.set(id, table);
    return table;
  }

  private readCapturedTables(): readonly SqliteTable[] {
    const database = this.requireDatabase();
    // Keep the original snapshot order. Use the PRAGMA directly so a user
    // table named pragma_table_list cannot hide SQLite's table classification.
    const ordinary = new Set(database.prepare('PRAGMA main.table_list').all()
      .filter((row) => row.type === 'table').map((row) => row.name));
    const rows = database.prepare(
      "SELECT name FROM sqlite_master WHERE type = 'table' " +
      "AND name NOT GLOB 'sqlite_*' AND name NOT GLOB '_debezium_*' ORDER BY name",
    ).all();
    const tables: SqliteTable[] = [];
    for (const row of rows) {
      const name = row.name;
      if (typeof name !== 'string' || !ordinary.has(name) || !matchesTable(this.options, name)) continue;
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

  private async initializeCaptureLog(previous: SourceOffset | null, signal: AbortSignal): Promise<void> {
    const database = this.requireDatabase();
    await retryBusy(() => database.exec('BEGIN IMMEDIATE'), signal);
    try {
      database.exec(
        'CREATE TABLE IF NOT EXISTS ' + sqliteQuoteIdentifier(CAPTURE_STATE_TABLE) +
        ' (capture_key TEXT PRIMARY KEY, log_table TEXT NOT NULL UNIQUE, schema_signature TEXT, ' +
        'compacted_id INTEGER NOT NULL DEFAULT 0, compacted_token TEXT)',
      );
      const stateTable = sqliteQuoteIdentifier(CAPTURE_STATE_TABLE);
      if (!database.prepare('PRAGMA table_info(' + stateTable + ')').all().some((c) => c.name === 'compacted_id')) {
        database.exec('ALTER TABLE ' + stateTable + ' ADD COLUMN compacted_id INTEGER NOT NULL DEFAULT 0');
        database.exec('ALTER TABLE ' + stateTable + ' ADD COLUMN compacted_token TEXT');
      }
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
        if (previous) {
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
      database.exec(
        'CREATE TABLE IF NOT EXISTS ' + sqliteQuoteIdentifier(SCHEMA_TABLE) +
        ' (schema_id TEXT PRIMARY KEY, table_name TEXT NOT NULL, signature TEXT NOT NULL)',
      );
      const columns = database.prepare('PRAGMA table_info(' + sqliteQuoteIdentifier(this.logTable) + ')').all();
      if (!columns.some((column) => column.name === 'schema_id')) {
        database.exec('ALTER TABLE ' + sqliteQuoteIdentifier(this.logTable) + ' ADD COLUMN schema_id TEXT');
      }
      const log = sqliteQuoteIdentifier(this.logTable);
      const tokenColumn = columns.find((column) => column.name === 'change_token');
      if (!tokenColumn?.notnull) {
        // SQLite requires constant defaults when adding a column to a populated
        // table. Upgraded logs use a trigger in place of the random default.
        if (!tokenColumn) database.exec('ALTER TABLE ' + log + ' ADD COLUMN change_token TEXT');
        const trigger = this.logTable + '_assign_token';
        const installed = database.prepare(
          "SELECT 1 FROM sqlite_master WHERE type = 'trigger' AND name = ? AND tbl_name = ?",
        ).get(trigger, this.logTable);
        if (!installed) {
          database.exec('UPDATE ' + log + ' SET change_token = hex(randomblob(16)) WHERE change_token IS NULL');
          database.exec('CREATE TRIGGER ' + sqliteQuoteIdentifier(trigger) +
            ' AFTER INSERT ON ' + log + ' WHEN NEW.change_token IS NULL BEGIN UPDATE ' + log +
            ' SET change_token = hex(randomblob(16)) WHERE change_id = NEW.change_id; END');
        }
      }
      // Older logs removed committed prefixes. A gap before the oldest
      // surviving row is only safe to replay from its immediate predecessor.
      database.prepare('UPDATE ' + stateTable + ' SET compacted_token = hex(randomblob(16)), ' +
        'compacted_id = COALESCE((SELECT MIN(change_id) - 1 FROM ' + log + '), ' +
        '(SELECT seq FROM sqlite_sequence WHERE name = ?), 0) ' +
        'WHERE capture_key = ? AND compacted_token IS NULL').run(this.logTable, this.captureKey);
      database.exec('CREATE INDEX IF NOT EXISTS ' + sqliteQuoteIdentifier(this.logTable + '_legacy_schema') +
        ' ON ' + sqliteQuoteIdentifier(this.logTable) + ' (table_name) WHERE schema_id IS NULL');
      database.exec('CREATE INDEX IF NOT EXISTS ' + sqliteQuoteIdentifier(this.logTable + '_pending_create') +
        ' ON ' + sqliteQuoteIdentifier(this.logTable) + " (table_name) WHERE operation='pending-create'");
      if (previous) this.requireLogReachesCheckpoint(previous);
      database.exec('COMMIT');
    } catch (error) {
      rollback(database);
      throw error;
    }
  }

  private tokenAt(changeId: bigint): string {
    const database = this.requireDatabase();
    const boundary = database.prepare('SELECT compacted_id, compacted_token FROM ' +
      sqliteQuoteIdentifier(CAPTURE_STATE_TABLE) + ' WHERE capture_key = ?');
    boundary.setReadBigInts(true);
    const saved = boundary.get(this.captureKey);
    const minimum = requiredBigInt(saved?.compacted_id, 'compacted_id');
    if (changeId < minimum) {
      throw new ConnectDataError('The SQLite capture log was compacted past the saved offset. ' +
        'Restore the matching offsets or use snapshotMode=always to establish a new snapshot');
    }
    if (changeId === minimum) return requiredString(saved?.compacted_token, 'compacted_token');
    const row = database.prepare('SELECT change_token FROM ' + sqliteQuoteIdentifier(this.logTable) +
      ' WHERE change_id = ?').get(changeId);
    if (!row) throw new ConnectDataError('SQLite capture history is missing at the saved offset. ' +
      'Restore the matching database or use snapshotMode=always to establish a new snapshot');
    return requiredString(row.change_token, 'change_token');
  }

  private requireLogReachesCheckpoint(previous: SourceOffset): void {
    const statement = this.requireDatabase().prepare('SELECT seq FROM sqlite_sequence WHERE name = ?');
    statement.setReadBigInts(true);
    const highest = requiredBigInt(statement.get(this.logTable)?.seq ?? 0n, 'change_id');
    if (this.lastCommittedChangeId !== null && this.lastCommittedChangeId > highest) {
      throw new ConnectDataError(
        `The saved SQLite offset ${this.lastCommittedChangeId} is ahead of the capture log, which ends at ${highest}. ` +
        'The database was probably restored from a backup. Use snapshotMode=always to establish a new snapshot',
      );
    }
    if (this.lastCommittedChangeId === null) return;
    // A restored copy can allocate the same id to another write, even if a
    // later row has the same payload. The token belongs to the original insert.
    const token = this.tokenAt(this.lastCommittedChangeId);
    if (previous.change_token === undefined && this.logTable === INTERNAL_LOG_TABLE && this.options.adoptLegacyLog) return;
    if (token !== previous.change_token) {
      throw new ConnectDataError('The saved offset cannot verify this SQLite capture history. ' +
        'Restore the matching database and offsets or use snapshotMode=always to establish a new snapshot');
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
      'committed_at INTEGER NOT NULL, schema_id TEXT, change_token TEXT NOT NULL DEFAULT (hex(randomblob(16))))',
    );
    this.requireDatabase().prepare('SELECT json_object(?, ?) AS json').get('ok', 1);
  }

  private async reconcileCaptureTriggers(
    hasCheckpoint: boolean,
    live: boolean,
    signal: AbortSignal,
  ): Promise<{ readonly tables: readonly SqliteTable[]; readonly schemaVersion: number }> {
    const database = this.requireDatabase();
    await retryBusy(() => database.exec('BEGIN IMMEDIATE'), signal);
    let transactionOpen = true;
    try {
      const tables = this.readCapturedTables();
      const signature = JSON.stringify({
        tables: tables.map(({ name, signature: tableSignature }) => [name, tableSignature]),
        includedColumns: this.options.columnInclude?.map(String) ?? null,
        excludedColumns: this.options.columnExclude?.map(String) ?? null,
      });
      const state = database.prepare(
        'SELECT schema_signature FROM ' + sqliteQuoteIdentifier(CAPTURE_STATE_TABLE) + ' WHERE capture_key = ?',
      ).get(this.captureKey);
      const storedSignature = typeof state?.schema_signature === 'string' ? state.schema_signature : null;
      // The trigger transaction may have committed before the first offset.
      // Reconcile changes to that schema before consuming its queued events.
      const resuming = hasCheckpoint || (!live && this.options.snapshotMode === 'no_data' && storedSignature !== null);
      const legacy = storedSignature === null && this.logTable === INTERNAL_LOG_TABLE && this.options.adoptLegacyLog;
      if (resuming && storedSignature === null && !legacy) {
        throw new ConnectDataError('SQLite capture schema changed while stopped. Use snapshotMode=always to establish a new snapshot');
      }
      const previous = storedSignature === null ? tables : capturedTablesFromSignature(storedSignature);
      const previousByName = new Map(previous.map((table) => [table.name, table]));
      const currentByName = new Map(tables.map((table) => [table.name, table]));
      const existing = new Map<string, string>();
      for (const trigger of database.prepare(
        "SELECT name, sql FROM sqlite_master WHERE type = 'trigger' AND sql IS NOT NULL",
      ).all()) {
        if (typeof trigger.name !== 'string' || typeof trigger.sql !== 'string') continue;
        if (trigger.name.startsWith(TRIGGER_PREFIX + this.captureSuffix + '_')) {
          existing.set(trigger.name, trigger.sql);
        } else if (this.logTable === INTERNAL_LOG_TABLE && /^__debezium_cdc_[0-9a-f]{24}_(ai|au|ad)$/.test(trigger.name)) {
          database.exec('DROP TRIGGER ' + sqliteQuoteIdentifier(trigger.name));
        }
      }

      const changed: Array<{ old?: SqliteTable; current?: SqliteTable; reset: boolean }> = [];
      for (const old of previous) {
        const current = currentByName.get(old.name);
        const missingTriggers = this.tableTriggers(old).some((trigger) => !existing.has(trigger.name));
        if (!current || old.signature !== current.signature || missingTriggers) {
          changed.push({ old, ...(current === undefined ? {} : { current }), reset: missingTriggers });
        }
      }
      for (const current of tables) {
        if (!previousByName.has(current.name)) changed.push({ current, reset: false });
      }
      if ((resuming || live) && !legacy && (changed.length > 0 || storedSignature !== signature)) {
        if (this.options.schemaChangeMode !== 'snapshot') {
          throw new ConnectDataError(resuming
            ? 'SQLite capture schema changed while stopped. Use snapshotMode=always or schemaChangeMode=snapshot to establish a new snapshot'
            : 'SQLite capture schema changed before its changes could be captured. Use schemaChangeMode=snapshot to reconcile tables');
        }
        if (storedSignature !== null) {
          const oldSettings = JSON.parse(storedSignature) as { includedColumns?: unknown; excludedColumns?: unknown };
          const newSettings = JSON.parse(signature) as { includedColumns?: unknown; excludedColumns?: unknown };
          if (JSON.stringify(oldSettings.includedColumns) !== JSON.stringify(newSettings.includedColumns) ||
            JSON.stringify(oldSettings.excludedColumns) !== JSON.stringify(newSettings.excludedColumns)) {
            throw new ConnectDataError('SQLite column filters changed. Use snapshotMode=always to establish a new snapshot');
          }
        }
      }

      const register = database.prepare(
        'INSERT OR IGNORE INTO ' + sqliteQuoteIdentifier(SCHEMA_TABLE) + ' (schema_id, table_name, signature) VALUES (?, ?, ?)',
      );
      for (const table of [...previous, ...tables]) register.run(schemaId(table), table.name, table.signature);
      // Older logs have no schema identifier. Their saved capture signature
      // describes the schema used by the triggers that produced those rows.
      const legacyRows = database.prepare(
        'SELECT 1 FROM ' + sqliteQuoteIdentifier(this.logTable) + ' WHERE schema_id IS NULL LIMIT 1',
      ).get();
      if (legacyRows !== undefined) {
        const attach = database.prepare(
          'UPDATE ' + sqliteQuoteIdentifier(this.logTable) + ' SET schema_id = ? WHERE table_name = ? AND schema_id IS NULL',
        );
        for (const table of previous) attach.run(schemaId(table), table.name);
      }

      database.prepare(
        'UPDATE ' + sqliteQuoteIdentifier(CAPTURE_STATE_TABLE) + ' SET schema_signature = ? WHERE capture_key = ?',
      ).run(signature, this.captureKey);
      const log = sqliteQuoteIdentifier(this.logTable);
      const expected = new Set<string>();
      for (const table of tables) {
        const definition = database.prepare("SELECT sql FROM sqlite_master WHERE type='table' AND name=?").get(table.name)?.sql;
        const desired = this.tableTriggers(table, requiredString(definition, 'table definition'));
        for (const trigger of desired) expected.add(trigger.name);
        const installed = desired.map((trigger) => existing.get(trigger.name)).filter((sql) => sql !== undefined);
        if (installed.length === desired.length && sameSqlList(installed, desired.map((trigger) => trigger.sql))) continue;
        for (const trigger of desired) database.exec('DROP TRIGGER IF EXISTS ' + sqliteQuoteIdentifier(trigger.name));
        for (const trigger of desired) database.exec(trigger.sql);
      }
      for (const triggerName of existing.keys()) {
        if (!expected.has(triggerName)) database.exec('DROP TRIGGER IF EXISTS ' + sqliteQuoteIdentifier(triggerName));
      }

      if ((resuming || live) && this.options.schemaChangeMode === 'snapshot' && !legacy) {
        // The schema event and its snapshot are durable log entries. A restart
        // resumes at the last acknowledged change_id, including mid-snapshot.
        const event = database.prepare(
          'INSERT INTO ' + sqliteQuoteIdentifier(this.logTable) +
          ' (table_name, operation, old_row_data, new_row_data, committed_at, schema_id) VALUES (?, ?, NULL, NULL, ?, ?)',
        );
        const now = Date.now();
        for (const change of changed) {
          if (change.old && (!change.current || change.reset) && matchesTable(this.options, change.old.name)) {
            event.run(change.old.name, 'D', now, schemaId(change.old));
          }
          if (!change.current) continue;
          const table = change.current;
          event.run(table.name, change.old && !change.reset ? 'A' : 'C', now, schemaId(table));
          // An old trigger cannot see newly added columns. Coalesce only
          // post-DDL inserts whose entire captured image still exists in the
          // durable replacement snapshot. Keep queued pre-DDL creates and
          // transient rows that no longer match the snapshot.
          const previousColumns = change.old?.columns.map((column) => column.name);
          if (previousColumns && !change.reset && previousColumns.length < table.columns.length &&
              previousColumns.every((name, i) => name === table.columns[i]?.name)) {
            database.prepare(
              "UPDATE " + log + " SET operation='snapshot-create' WHERE operation='pending-create' AND table_name=? " +
              "AND new_row_data IN (SELECT " + jsonObjectExpression('snapshot', previousColumns) +
              " FROM " + sqliteQuoteIdentifier(table.name) + " AS snapshot)",
            ).run(table.name);
          }
          const values = jsonObjectExpression('snapshot', table.columns.map((column) => column.name));
          database.exec(
            'INSERT INTO ' + sqliteQuoteIdentifier(this.logTable) +
            ' (table_name, operation, old_row_data, new_row_data, committed_at, schema_id) SELECT ' +
            quoteSqlLiteral(table.name) + ", 'r', NULL, " + values + ', ' + now + ', ' + quoteSqlLiteral(schemaId(table)) +
            ' FROM ' + sqliteQuoteIdentifier(table.name) + ' AS snapshot',
          );
        }
      }
      // For unrelated DDL, or a row that disappeared, retain the old event.
      database.exec("UPDATE " + log + " SET operation='c' WHERE operation='pending-create'");
      // A concurrent DDL commit after this transaction must trigger another reconciliation.
      const schemaVersion = this.readSchemaVersion();
      database.exec('COMMIT');
      transactionOpen = false;
      return Object.freeze({ tables, schemaVersion });
    } catch (error) {
      if (transactionOpen) rollback(database);
      throw error;
    }
  }

  private tableTriggers(table: SqliteTable, definition?: string): readonly { readonly name: string; readonly sql: string }[] {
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
    const schema = quoteSqlLiteral(schemaId(table));
    // Check the table itself, not schema_version: another table's DDL has
    // no bearing on the row image captured here.
    const createOperation = definition === undefined ? "'c'" :
      "CASE WHEN (SELECT sql FROM sqlite_master WHERE type='table' AND name=" + quoteSqlLiteral(table.name) +
      ") IS " + quoteSqlLiteral(definition) + " THEN 'c' ELSE 'pending-create' END";
    const columns = ' (table_name, operation, old_row_data, new_row_data, committed_at, schema_id) VALUES (';
    return Object.freeze([
      Object.freeze({ name: insertName, sql: 'CREATE TRIGGER ' + insertId + ' AFTER INSERT ON ' + tableId + ' BEGIN ' +
        'INSERT INTO ' + logTable + columns +
        quoteSqlLiteral(table.name) + ', ' + createOperation + ', NULL, ' + newRow + ', ' + committedAt + ', ' + schema + '); END' }),
      Object.freeze({ name: updateName, sql: 'CREATE TRIGGER ' + updateId + ' AFTER UPDATE ON ' + tableId + ' BEGIN ' +
        'INSERT INTO ' + logTable + columns +
        quoteSqlLiteral(table.name) + ", 'u', " + oldRow + ', ' + newRow + ', ' + committedAt + ', ' + schema + '); END' }),
      Object.freeze({ name: deleteName, sql: 'CREATE TRIGGER ' + deleteId + ' AFTER DELETE ON ' + tableId + ' BEGIN ' +
        'INSERT INTO ' + logTable + columns +
        quoteSqlLiteral(table.name) + ", 'd', " + oldRow + ', NULL, ' + committedAt + ', ' + schema + '); END' }),
    ]);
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
      'SELECT COALESCE((SELECT MAX(change_id) FROM ' + sqliteQuoteIdentifier(this.logTable) +
      '), compacted_id) AS change_id FROM ' + sqliteQuoteIdentifier(CAPTURE_STATE_TABLE) + ' WHERE capture_key = ?',
    );
    statement.setReadBigInts(true);
    return requiredBigInt(statement.get(this.captureKey)?.change_id, 'change_id');
  }

  private async compactCommittedLog(checkpoint: 'pending' | 'flushed'): Promise<void> {
    const committed = this.lastCommittedChangeId;
    const signal = this.signal;
    if (committed === null || committed < this.nextCompactionCheck) return;
    if (signal === null || this.sourceOffsets === undefined) return;
    const threshold = BigInt(this.options.logCompactionThreshold);
    const count = this.requireDatabase().prepare(
      'SELECT COUNT(*) AS row_count FROM ' + sqliteQuoteIdentifier(this.logTable) + ' WHERE change_id <= ?',
    );
    count.setReadBigInts(true);
    const depth = requiredBigInt((await retryBusy(() => count.get(committed), signal))?.row_count, 'row_count');
    // Each new id adds at most one log row. Gaps can bring the next check
    // forward, so always verify the actual depth before deleting anything.
    if (depth < threshold) {
      this.nextCompactionCheck = committed + (threshold - depth);
      return;
    }
    // A periodic Engine may still have the acknowledged offset in memory.
    // Keep the log until its checkpoint has reached the backing store.
    if (checkpoint === 'pending') await this.sourceOffsets.flush?.();
    await retryBusy(() => {
      const database = this.requireDatabase();
      database.exec('BEGIN IMMEDIATE');
      try {
        // Retain the last acknowledged identity in the same transaction as
        // the deletion. A restart can still verify it after an empty snapshot.
        const token = this.tokenAt(committed);
        database.prepare('UPDATE ' + sqliteQuoteIdentifier(CAPTURE_STATE_TABLE) +
          ' SET compacted_id = ?, compacted_token = ? WHERE capture_key = ?').run(committed, token, this.captureKey);
        database.prepare('DELETE FROM ' + sqliteQuoteIdentifier(this.logTable) + ' WHERE change_id <= ?').run(committed);
        database.exec('COMMIT');
      } catch (error) {
        rollback(database);
        throw error;
      }
    }, signal);
    this.nextCompactionCheck = committed + threshold;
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
  /** The same records as a set, because every one of them is looked up. */
  readonly members: ReadonlySet<SourceRecord>;
  readonly processed: Set<SourceRecord>;
  readonly resolve: () => void;
  readonly reject: (error: unknown) => void;
  settled: boolean;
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
    this.pending = { records: Object.freeze([...records]), members: new Set(records), processed: new Set(), resolve, reject, settled: false };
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
    if (batch === null || !batch.members.has(record)) {
      throw new ConnectDataError('SQLite source task received a commit for a record outside the active batch');
    }
    if (batch.processed.has(record)) throw new ConnectDataError('SQLite source task record was committed more than once');
    batch.processed.add(record);
  }

  async commitActiveBatch(beforeRelease: (changeId: bigint) => Promise<void>): Promise<void> {
    const batch = this.active;
    if (batch === null) throw new ConnectDataError('SQLite source task has no active record batch to commit');
    if (batch.processed.size !== batch.records.length) {
      throw new ConnectDataError(
        'SQLite source task committed ' + batch.processed.size + ' of ' + batch.records.length + ' records',
      );
    }
    const lastRecord = batch.records[batch.records.length - 1];
    const changeId = lastRecord === undefined ? null : offsetChangeId(lastRecord.sourceOffset);
    // Releasing the producer lets schema reconciliation start a transaction
    // on the same connection. Finish compaction before waking it.
    if (changeId !== null) await beforeRelease(changeId);
    this.active = null;
    this.settle(batch, null);
    this.wakeWriters();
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

function schemaId(table: SqliteTable): string {
  return createHash('sha256').update(JSON.stringify([table.name, table.signature])).digest('hex');
}

function tableFromSignature(name: string, signature: string): SqliteTable {
  let raw: unknown;
  try { raw = JSON.parse(signature) as unknown; } catch (error) {
    throw new ConnectDataError('SQLite capture contains an invalid table schema', { cause: error });
  }
  if (!Array.isArray(raw)) throw new ConnectDataError('SQLite capture contains an invalid table schema');
  const columns = raw.map((entry: unknown): SqliteColumn => {
    if (!Array.isArray(entry) || entry.length !== 6 || typeof entry[0] !== 'string' ||
      typeof entry[1] !== 'string' || typeof entry[2] !== 'boolean' ||
      (entry[3] !== null && typeof entry[3] !== 'string') ||
      !Number.isSafeInteger(entry[4]) || entry[4] < 0 || !Number.isSafeInteger(entry[5]) || entry[5] < 0) {
      throw new ConnectDataError('SQLite capture contains an invalid column schema');
    }
    return Object.freeze({
      name: entry[0], declaredType: entry[1], notNull: entry[2], defaultExpression: entry[3],
      primaryKeyOrder: entry[4], hidden: entry[5],
    });
  });
  const primaryKeyColumnNames = columns.filter((column) => column.primaryKeyOrder > 0)
    .sort((left, right) => left.primaryKeyOrder - right.primaryKeyOrder).map((column) => column.name);
  return Object.freeze({ name, signature, columns: Object.freeze(columns), primaryKeyColumnNames: Object.freeze(primaryKeyColumnNames) });
}

function capturedTablesFromSignature(signature: string): readonly SqliteTable[] {
  let raw: unknown;
  try { raw = JSON.parse(signature) as unknown; } catch (error) {
    throw new ConnectDataError('SQLite capture contains an invalid schema signature', { cause: error });
  }
  if (typeof raw !== 'object' || raw === null || !('tables' in raw) || !Array.isArray(raw.tables)) {
    throw new ConnectDataError('SQLite capture contains an invalid schema signature');
  }
  const names = new Set<string>();
  return raw.tables.map((entry: unknown) => {
    if (!Array.isArray(entry) || entry.length !== 2 || typeof entry[0] !== 'string' ||
      typeof entry[1] !== 'string' || names.has(entry[0])) {
      throw new ConnectDataError('SQLite capture contains an invalid table signature');
    }
    names.add(entry[0]);
    return tableFromSignature(entry[0], entry[1]);
  });
}

function* snapshotRows(database: DatabaseSync, table: SqliteTable): Generator<Readonly<Record<string, unknown>>> {
  // Some node:sqlite releases truncate TEXT at NUL. Quote text in SQLite
  // on those builds and keep INTEGER, REAL and BLOB in their native types.
  const quoteText = database.prepare('SELECT char(0) AS nul').get()?.nul !== '\0';
  const projection = quoteText ? table.columns.map(({ name }) => {
    const id = sqliteQuoteIdentifier(name);
    return "CASE typeof(" + id + ") WHEN 'text' THEN json_quote(" + id + ') ELSE ' + id + ' END AS ' + id;
  }).join(', ') : '*';
  const statement = database.prepare('SELECT ' + projection + ' FROM ' + sqliteQuoteIdentifier(table.name));
  statement.setReadBigInts(true);
  for (const row of statement.iterate()) {
    if (quoteText) {
      for (const { name } of table.columns) {
        const value = row[name];
        if (typeof value === 'string') row[name] = JSON.parse(value);
      }
    }
    yield row;
  }
}

function jsonObjectExpression(alias: 'OLD' | 'NEW' | 'snapshot', columns: readonly string[]): string {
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

function jsonObjectChunk(alias: 'OLD' | 'NEW' | 'snapshot', columns: readonly string[]): string {
  const pairs = columns.flatMap((column) => [quoteSqlLiteral(column), jsonColumnValue(alias, column)]);
  return 'json_object(' + pairs.join(', ') + ')';
}

function jsonColumnValue(alias: 'OLD' | 'NEW' | 'snapshot', column: string): string {
  const value = alias + '.' + sqliteQuoteIdentifier(column);
  return 'CASE typeof(' + value + ') ' +
    "WHEN 'integer' THEN json(json_object('$debezium_integer', CAST(" + value + ' AS TEXT))) ' +
    "WHEN 'real' THEN json(json_object('$debezium_real', printf('%!.17g', " + value + '))) ' +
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

function offsetFor(changeId: bigint, snapshot: string, changeToken: string): SourceOffset {
  return Object.freeze({ change_id: changeId, snapshot, change_token: changeToken });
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

/** Ends a failed transaction without hiding why it failed; SQLite has already ended it after some errors. */
function rollback(database: DatabaseSync): void {
  try {
    database.exec('ROLLBACK');
  } catch {
    // No transaction is active any more.
  }
}

async function retryBusy<Result>(operation: () => Result, signal: AbortSignal): Promise<Result> {
  let delay = 10;
  for (;;) {
    if (signal.aborted) throw signal.reason ?? new Error('SQLite source task stopped');
    try {
      return operation();
    } catch (error) {
      const code = typeof error === 'object' && error !== null && 'errcode' in error ? error.errcode : undefined;
      if (typeof code !== 'number' || (code & 0xff) !== 5) throw error;
      await wait(delay, signal);
      delay = Math.min(delay * 2, 250);
    }
  }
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
