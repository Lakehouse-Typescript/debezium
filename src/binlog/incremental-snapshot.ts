import { setTimeout as sleep } from 'node:timers/promises';
import type { RowDataPacket } from 'mysql2';
import type { SourceOffset } from '../connect/connector.js';
import { ConnectDataError } from '../connect/data.js';
import type { SourceRecord } from '../connect/record.js';
import type { SchemaChangeTable } from '../connect/schema-change.js';
import { warnSkippedSnapshot, type StandardSignalCommand } from '../connect/signals.js';
import type { BinlogTableName } from './ddl.js';
import { isIncludedTable, isSignalTable, type NormalizedBinlogOptions } from './options.js';
import type { BinlogRecordFactory, BinlogRow, BinlogTableContext } from './records.js';
import {
  isRetryableServerError,
  openBinlogConnection,
  quoteIdentifier,
  quoteTable,
  readTables,
  type BinlogConnection,
} from './server.js';
import { buildBinlogChunkPredicate, createBinlogIncrementalSnapshotContext, serializeBinlogKey } from './snapshot-keys.js';
import { rowBytes, selectList, type EmitRecords } from './snapshot.js';

type WindowAction = 'snapshot-window-open' | 'snapshot-window-close';
type ExecuteSnapshot = Extract<StandardSignalCommand, { readonly action: 'execute-snapshot' }>;

export interface IncrementalSnapshotHost {
  readonly options: NormalizedBinlogOptions;
  readonly factory: BinlogRecordFactory;
  readonly signal: AbortSignal;
  /** The offset up to which streamed changes have been delivered. */
  readonly offset: () => SourceOffset;
  readonly emit: EmitRecords;
  readonly fail: (error: Error) => void;
  /** Runs queries on a connection of their own and repeats them when it is lost. */
  readonly withConnection: <T>(operation: (connection: BinlogConnection) => Promise<T>) => Promise<T>;
}

/** The rows of one chunk, from which streamed changes remove the ones they supersede. */
interface Window {
  readonly table: SchemaChangeTable;
  readonly keyColumns: readonly SnapshotKeyColumn[];
  readonly rows: Map<string, BinlogRow>;
  readonly changedKeys: Set<string>;
  readonly metadata: Record<string, string>;
  /** Set when the table was altered while the window was open, so that its rows may not fit their definition. */
  stale: boolean;
}

interface SnapshotKeyColumn {
  readonly name: string;
  /** The expression that sorts and compares like the column's index. */
  readonly expression: string;
  /** The name under which a chunk query returns the value of the expression. */
  readonly alias: string;
}

/** Reads tables in chunks while streaming goes on, using signal rows in the binlog to order both. */
export class BinlogIncrementalSnapshots {
  private context;
  private window: Window | null = null;
  private run: Promise<void> | null = null;
  private connection: BinlogConnection | null = null;
  private table: SchemaChangeTable | null = null;
  /** The table whose definition is being read, and whether it changed meanwhile. */
  private reading: { readonly name: BinlogTableName; changed: boolean } | null = null;
  private streaming = false;
  private readonly watermarks = new Map<string, (error?: unknown) => void>();

  constructor(private readonly host: IncrementalSnapshotHost, offset: SourceOffset | null) {
    this.context = createBinlogIncrementalSnapshotContext(offset ?? undefined);
  }

  /** Adds the state of a running snapshot to an offset. */
  withState(offset: SourceOffset): SourceOffset {
    return this.context.store(offset) as SourceOffset;
  }

  /** Starts or resumes requested snapshots, which need streaming to see their signal rows. */
  startStreaming(): void {
    this.streaming = true;
    this.startPending();
  }

  async execute(signalId: string, command: ExecuteSnapshot): Promise<void> {
    if (command.type !== 'INCREMENTAL') {
      throw new ConnectDataError('MySQL and MariaDB signal snapshots support type=INCREMENTAL');
    }
    if (this.host.options.signalDataCollections.length === 0) {
      throw new ConnectDataError('MySQL and MariaDB incremental snapshots require signal.data.collection');
    }
    const patterns = command.dataCollections.map((pattern) => compile(pattern));
    const { options } = this.host;
    const tables = await this.host.withConnection((connection) => readTables(
      connection,
      (database, table) => isIncludedTable(options, database, table) && !isSignalTable(options, database, table) &&
        patterns.some((pattern) => pattern.test(`${database}.${table}`)),
      { includeComments: false, signal: this.host.signal },
    ));
    if (tables.length === 0) {
      throw new ConnectDataError('The incremental snapshot signal did not match any captured tables');
    }
    this.context.addDataCollectionNamesToSnapshot(
      signalId,
      tables.map(({ table }) => `${table.database}.${table.name}`),
      command.additionalConditions,
      command.surrogateKey ?? '',
    );
    this.startPending();
  }

  requestStop(collections: readonly string[] | null): void {
    collections?.forEach(compile);
    this.context.requestSnapshotStop(collections);
  }

  pause(): void {
    this.context.pauseSnapshot();
  }

  resume(): void {
    this.context.resumeSnapshot();
    this.startPending();
  }

  /** Drops the rows of the open window that a streamed change supersedes. */
  rowChanged(table: BinlogTableContext, before: BinlogRow | null, after: BinlogRow | null): void {
    const window = this.window;
    if (window === null || !this.context.deduplicationNeeded ||
      window.table.database !== table.table.database || window.table.name !== table.table.name) return;
    for (const row of [before, after]) {
      if (row === null) continue;
      const key = this.rowKey(window, table, row);
      window.changedKeys.add(key);
      window.rows.delete(key);
    }
  }

  tableChanged(table: BinlogTableName): void {
    if (this.reading?.name.database === table.database && this.reading.name.name === table.name) this.reading.changed = true;
    if (this.table?.database !== table.database || this.table.name !== table.name) return;
    this.table = null;
    if (this.window !== null) this.window.stale = true;
  }

  /** Handles a signal row that marks the start or end of a chunk. */
  async windowSignal(id: string, action: WindowAction): Promise<void> {
    if (action === 'snapshot-window-open') {
      this.context.openWindow(id);
    } else if (this.context.closeWindow(id) && this.window !== null && !this.window.stale) {
      try {
        await this.emitWindow(this.window);
      } catch (error) {
        // The snapshot skips the table or stops the connector.
        const fail = this.watermarks.get(id);
        if (fail === undefined) throw error;
        fail(error);
      }
    }
    this.watermarks.get(id)?.();
  }

  private async emitWindow(window: Window): Promise<void> {
    const { factory, options } = this.host;
    const context = factory.context(window.table);
    const base = this.host.offset();
    const position = {
      filename: String(base.file ?? ''),
      position: Number(base.pos ?? 0),
      timestamp: Date.now(),
      gtid: null,
      snapshot: 'incremental',
    } as const;
    let batch: SourceRecord[] = [];
    let bytes = 0;
    let delivered = this.context.lastEventKey;
    try {
      for (const row of window.rows.values()) {
        this.context.sendEvent(window.keyColumns.map((column) => row[column.alias]));
        batch.push(...factory.rowChange(context, 'r', null, row, position, 0, this.withState(base)));
        bytes += rowBytes(row);
        if (batch.length >= options.snapshotFetchSize) {
          await this.host.emit(batch, bytes);
          delivered = this.context.lastEventKey;
          batch = [];
          bytes = 0;
        }
      }
      await this.host.emit(batch, bytes);
    } catch (error) {
      this.context.sendEvent(delivered);
      throw error;
    }
  }

  /** Compares keys by their converted values, because queries and the binlog deliver some types differently. */
  private rowKey(window: Window, context: BinlogTableContext, row: BinlogRow): string {
    return serializeBinlogKey(this.host.factory.convertedValues(context, window.keyColumns.map((column) => column.name), row));
  }

  private startPending(): void {
    if (this.run !== null || !this.streaming || !this.context.snapshotRunning || this.host.signal.aborted) return;
    const run = this.runChunks().catch((error: unknown) => {
      if (!this.host.signal.aborted) this.host.fail(error instanceof Error ? error : new Error(String(error)));
    }).finally(() => {
      if (this.run === run) this.run = null;
      if (!this.context.snapshotPaused) this.startPending();
    });
    this.run = run;
  }

  private async runChunks(): Promise<void> {
    const { signal, options } = this.host;
    let failures = 0;
    while (!signal.aborted && this.context.snapshotRunning) {
      this.applyStopRequests();
      if (this.context.snapshotPaused) {
        await sleep(100, undefined, { signal }).catch(() => undefined);
        continue;
      }
      if (!this.context.snapshotRunning) break;
      try {
        await this.readChunk();
        failures = 0;
      } catch (error) {
        this.closeConnection();
        this.window = null;
        this.table = null;
        if (signal.aborted) return;
        const current = this.context.currentDataCollection;
        if (!isRetryableServerError(error) && current !== null && this.context.beforeFirstRow) {
          warnSkippedSnapshot(current.identifier, error);
          this.context.nextDataCollection();
          continue;
        }
        if (!isRetryableServerError(error) || failures >= options.reconnect.maxRetries) throw error;
        // The chunk is read again under a new id, so signal rows of this attempt are ignored when they arrive.
        await sleep(Math.min(options.reconnect.initialDelayMs * 2 ** Math.min(failures++, 30), options.reconnect.maxDelayMs), undefined, { signal })
          .catch(() => undefined);
      }
    }
    this.closeConnection();
    if (!this.context.snapshotRunning) this.context.unsetCorrelationId();
  }

  private async readDefinition(connection: BinlogConnection, name: BinlogTableName): Promise<SchemaChangeTable | null> {
    const { includeSchemaComments: includeComments } = this.host.options;
    try {
      for (;;) {
        const reading = this.reading = { name, changed: false };
        const tables = await readTables(connection, () => true, { includeComments, only: name });
        if (!reading.changed) return tables[0]?.table ?? null;
      }
    } finally {
      this.reading = null;
    }
  }

  private async readChunk(): Promise<void> {
    const current = this.context.currentDataCollection!;
    const connection = this.connection ??= await openBinlogConnection(this.host.options.connection);
    const chunkId = this.context.startNewChunk();
    const separator = current.identifier.indexOf('.');
    const name = { database: current.identifier.slice(0, separator), name: current.identifier.slice(separator + 1) };
    if (this.table?.database !== name.database || this.table.name !== name.name) this.table = null;
    const metadata: Record<string, string> = {
      openWindowTimestamp: new Date().toISOString(),
      ...(current.correlationId === null ? {} : { correlationId: current.correlationId }),
      dataCollectionId: current.identifier,
    };
    this.window = null;
    await this.writeWatermark(connection, `${chunkId}-open`, 'snapshot-window-open', name.database, metadata);
    if (this.host.signal.aborted) return;

    // The definition is read while the window is open: any later change to the table is seen before the window closes.
    this.table ??= await this.readDefinition(connection, name);
    const table = this.table;
    if (table === null) {
      warnSkippedSnapshot(current.identifier, 'the table no longer exists');
      this.context.nextDataCollection();
      return;
    }
    const keyColumns = this.keyColumns(table, current.surrogateKey);
    const window: Window = { table, keyColumns, rows: new Map(), changedKeys: new Set(), metadata, stale: false };
    this.window = window;
    let lastKey: readonly unknown[] | null = null;
    let finished: boolean;
    try {
      const rows = await this.selectChunk(connection, window, current.additionalCondition);
      finished = rows.length < this.host.options.incrementalSnapshotChunkSize;
      const context = this.host.factory.context(table);
      for (const row of rows) {
        const key = this.rowKey(window, context, row);
        if (!window.changedKeys.has(key)) window.rows.set(key, row);
      }
      const last = rows.at(-1);
      if (last !== undefined) lastKey = keyColumns.map((column) => last[column.alias]);
      if (lastKey !== null && serializeBinlogKey(lastKey) === serializeBinlogKey(this.context.maximumKey!)) finished = true;
    } catch (error) {
      const code = (error as { readonly code?: unknown }).code;
      if (code !== 'ER_BAD_FIELD_ERROR' && code !== 'ER_NO_SUCH_TABLE' && code !== 'ER_TABLE_DEF_CHANGED') throw error;
      // The table changed since its definition was read. If the binlog does not say so, the error is a real one.
      window.rows.clear();
      await this.writeWatermark(connection, `${chunkId}-close`, 'snapshot-window-close', name.database, metadata);
      if (!window.stale) throw error;
      this.window = null;
      return;
    }
    await this.writeWatermark(connection, `${chunkId}-close`, 'snapshot-window-close', name.database, metadata);
    this.window = null;
    if (window.stale || this.host.signal.aborted) return;
    if (lastKey !== null) this.context.nextChunkPosition(lastKey);
    // A stop request may have moved on to another table while the window was open.
    if (finished && this.context.currentDataCollection === current) this.context.nextDataCollection();
  }

  private async selectChunk(connection: BinlogConnection, window: Window, condition: string): Promise<readonly BinlogRow[]> {
    const { table, keyColumns } = window;
    const from = quoteTable(table as { database: string; name: string });
    const expressions = keyColumns.map((column) => column.expression);
    let maximumKey = this.context.maximumKey;
    if (maximumKey === null) {
      const [rows] = await connection.query<RowDataPacket[]>(
        `SELECT ${keyColumns.map((column) => `${column.expression} AS ${quoteIdentifier(column.alias)}`).join(', ')} FROM ${from}` +
        `${condition.trim().length === 0 ? '' : ` WHERE (${condition})`} ` +
        `ORDER BY ${expressions.map((expression) => `${expression} DESC`).join(', ')} LIMIT 1`,
      );
      const row = rows[0];
      if (row === undefined) return [];
      maximumKey = keyColumns.map((column) => row[column.alias]);
      this.context.setMaximumKey(maximumKey);
    }
    const predicate = buildBinlogChunkPredicate(expressions, this.context.chunkEnd, maximumKey, condition);
    const aliases = keyColumns.filter((column) => column.alias !== column.name)
      .map((column) => `, ${column.expression} AS ${quoteIdentifier(column.alias)}`);
    const [rows] = await connection.query<RowDataPacket[]>(
      `SELECT ${selectList(table)}${aliases.join('')} FROM ${from} WHERE ${predicate.sql} ` +
      `ORDER BY ${expressions.join(', ')} LIMIT ${this.host.options.incrementalSnapshotChunkSize}`,
      [...predicate.values] as never,
    );
    return rows;
  }

  private keyColumns(table: SchemaChangeTable, surrogateKey: string): readonly SnapshotKeyColumn[] {
    const names = surrogateKey.trim().length === 0
      ? this.host.factory.context(table).keyColumns
      : surrogateKey.split(',').map((column) => column.trim()).filter((column) => column.length > 0);
    if (names.length === 0) {
      throw new ConnectDataError(`MySQL and MariaDB incremental snapshots require a primary key for '${table.database}.${table.name}'`);
    }
    return names.map((name, index) => {
      const column = table.columns.find((candidate) => candidate.name === name);
      if (column === undefined) {
        throw new ConnectDataError(`Incremental snapshot key column '${name}' is not present in '${table.database}.${table.name}'`);
      }
      const quoted = `${quoteTable(table as { database: string; name: string })}.${quoteIdentifier(name)}`;
      // ENUM and SET columns sort by their number but compare with text by their label.
      if (column.typeName === 'enum' || column.typeName === 'set') {
        return { name, expression: `(${quoted} + 0)`, alias: `__debezium_key_${index}` };
      }
      return { name, expression: quoted, alias: name };
    });
  }

  /** Writes a signal row and waits until streaming has reached it. */
  private async writeWatermark(
    connection: BinlogConnection,
    id: string,
    action: WindowAction,
    database: string,
    metadata: Record<string, string>,
  ): Promise<void> {
    const { signalDataCollections, incrementalSnapshotWatermarkingStrategy: strategy } = this.host.options;
    const target = signalDataCollections.length === 1
      ? signalDataCollections[0]
      : signalDataCollections.find((candidate) => candidate.database === database);
    if (target === undefined) {
      throw new ConnectDataError('MySQL and MariaDB incremental snapshots require signal.data.collection');
    }
    const table = quoteTable({ database: target.database, name: target.table });
    const { signal } = this.host;
    let settle!: (error?: unknown) => void;
    const reached = new Promise<void>((resolve, reject) => {
      settle = (error) => error === undefined ? resolve() : reject(error);
    });
    // The stream can fail the chunk before the query that wrote the watermark returns.
    reached.catch(() => undefined);
    this.watermarks.set(id, settle);
    const onAbort = (): void => settle();
    signal.addEventListener('abort', onAbort, { once: true });
    try {
      if (action === 'snapshot-window-close' && strategy === 'insert_delete') {
        await connection.query(`DELETE FROM ${table} WHERE id = ?`, [id.replace(/-close$/, '-open')]);
      } else {
        const data = action === 'snapshot-window-open'
          ? metadata
          : { ...metadata, closeWindowTimestamp: new Date().toISOString() };
        await connection.query(`INSERT INTO ${table} (id, type, data) VALUES (?, ?, ?)`, [id, action, JSON.stringify(data)]);
      }
      if (!signal.aborted) await reached;
    } finally {
      signal.removeEventListener('abort', onAbort);
      this.watermarks.delete(id);
    }
  }

  private applyStopRequests(): void {
    this.context.applySnapshotStops();
  }

  private closeConnection(): void {
    this.connection?.destroy();
    this.connection = null;
  }

  async close(): Promise<void> {
    this.closeConnection();
    for (const resolve of this.watermarks.values()) resolve();
    await this.run;
  }
}

function compile(pattern: string): RegExp {
  try {
    return new RegExp(`^(?:${pattern})$`, 'i');
  } catch (error) {
    throw new ConnectDataError(`Invalid incremental snapshot data-collection pattern '${pattern}'`, { cause: error });
  }
}
