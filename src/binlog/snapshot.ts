import type { Connection as CallbackConnection, RowDataPacket } from 'mysql2';
import type { SourceOffset } from '../connect/connector.js';
import { ConnectDataError } from '../connect/data.js';
import type { SourceRecord } from '../connect/record.js';
import type { SchemaChangeTable } from '../connect/schema-change.js';
import { isGeometryColumn } from './columns.js';
import {
  isIncludedTable,
  isSignalTable,
  isStoredSchemaHistoryTable,
  matchesAny,
  type NormalizedBinlogOptions,
} from './options.js';
import type { BinlogEventPosition, BinlogRecordFactory, BinlogRow, SnapshotMarker } from './records.js';
import {
  openBinlogConnection,
  quoteIdentifier,
  quoteTable,
  readBinlogCoordinates,
  readTables,
  type BinlogConnection,
  type BinlogCoordinates,
  type CapturedTable,
} from './server.js';

/** Bytes of row data after which a batch is handed over before it has its full number of rows. */
const MAX_BATCH_BYTES = 16 * 1024 * 1024;
const POSITION_ATTEMPTS = 10;
const ACCESS_DENIED = new Set([
  'ER_ACCESS_DENIED_ERROR', 'ER_DBACCESS_DENIED_ERROR', 'ER_SPECIFIC_ACCESS_DENIED_ERROR', 'ER_TABLEACCESS_DENIED_ERROR',
]);

export type EmitRecords = (records: readonly SourceRecord[], bytes: number) => Promise<void>;

/** Reads the captured tables as they were at one binlog position. */
export class BinlogInitialSnapshot {
  private connection: BinlogConnection | null = null;
  private locked = false;
  private closed = false;

  constructor(private readonly options: NormalizedBinlogOptions, private readonly signal: AbortSignal) {}

  /** Opens the snapshot and returns its position with the table definitions that applied there. */
  async begin(): Promise<{ readonly coordinates: BinlogCoordinates; readonly tables: readonly CapturedTable[] }> {
    const connection = await openBinlogConnection(this.options.connection);
    this.connection = connection;
    try {
      this.signal.throwIfAborted();
      await connection.query('SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ');
      // A slow consumer leaves the server waiting between rows; its default of 60 seconds would end the snapshot.
      await connection.query('SET SESSION net_write_timeout = 86400');
      const coordinates = await this.lockWrites(connection)
        ? await readBinlogCoordinates(connection)
        : await this.positionWithoutLock(connection);
      const tables = await readTables(
        connection,
        (database, table) => isStoredSchemaHistoryTable(this.options, database, table) ||
          isIncludedTable(this.options, database, table) || isSignalTable(this.options, database, table),
        {
          includeComments: this.options.includeSchemaComments,
          includeDdl: (database, table) => this.options.includeSchemaChanges && isIncludedTable(this.options, database, table),
          signal: this.signal,
        },
      );
      if (this.locked) {
        await connection.query('START TRANSACTION WITH CONSISTENT SNAPSHOT');
        if (this.options.snapshotLockingMode === 'minimal') await this.unlockWrites(connection);
      }
      return { coordinates, tables };
    } catch (error) {
      await this.close();
      throw error;
    }
  }

  private async lockWrites(connection: BinlogConnection): Promise<boolean> {
    if (this.options.snapshotLockingMode === 'none') return false;
    await connection.query(`SET SESSION lock_wait_timeout = ${Math.max(1, Math.ceil(this.options.snapshotLockTimeoutMs / 1_000))}`);
    try {
      await connection.query('FLUSH TABLES WITH READ LOCK');
    } catch (error) {
      const code = (error as { readonly code?: unknown }).code;
      if (typeof code === 'string' && ACCESS_DENIED.has(code)) {
        process.emitWarning(
          'The connector account may not take the global read lock (RELOAD privilege); ' +
          'changes made while the snapshot starts can be delivered twice',
          { code: 'DEBEZIUM_SNAPSHOT_WITHOUT_LOCK' },
        );
        return false;
      }
      if (code === 'ER_LOCK_WAIT_TIMEOUT') {
        throw new ConnectDataError(
          'Timed out waiting for the global read lock; end long-running statements or raise snapshot.lock.timeout.ms',
          { cause: error },
        );
      }
      throw error;
    }
    this.locked = true;
    return true;
  }

  /**
   * Starts the snapshot between two equal binlog positions. On a server that never stops writing it settles for the
   * position before the snapshot: changes made in between are then in the snapshot and are streamed again.
   */
  private async positionWithoutLock(connection: BinlogConnection): Promise<BinlogCoordinates> {
    for (let attempt = 1; ; attempt++) {
      const before = await readBinlogCoordinates(connection);
      await connection.query('START TRANSACTION WITH CONSISTENT SNAPSHOT');
      const after = await readBinlogCoordinates(connection);
      if (attempt === POSITION_ATTEMPTS || (before.filename === after.filename && before.position === after.position)) {
        return before;
      }
      await connection.query('ROLLBACK');
    }
  }

  private async unlockWrites(connection: BinlogConnection): Promise<void> {
    if (!this.locked) return;
    this.locked = false;
    await connection.query('UNLOCK TABLES');
  }

  /** Emits schema changes and rows, with Debezium's markers for the first and last record of a table and the snapshot. */
  async emit(
    coordinates: BinlogCoordinates,
    tables: readonly CapturedTable[],
    include: { readonly data: boolean; readonly schema: boolean },
    factory: BinlogRecordFactory,
    emit: EmitRecords,
  ): Promise<void> {
    const connection = this.connection;
    if (connection === null) throw new ConnectDataError('The snapshot has not been opened');
    const captured = tables.filter(({ table }) => isIncludedTable(this.options, table.database!, table.name!));
    const offset = (complete: boolean): SourceOffset => Object.freeze({
      file: coordinates.filename,
      pos: coordinates.position,
      ...(coordinates.gtids === null ? {} : { gtids: coordinates.gtids }),
      snapshot: complete ? 'last' : 'true',
    });
    const running = offset(false);
    const timestamp = Date.now();
    const position = (snapshot: SnapshotMarker): BinlogEventPosition => ({
      filename: coordinates.filename,
      position: coordinates.position,
      timestamp,
      gtid: null,
      snapshot,
    });
    if (include.schema && this.options.includeSchemaChanges) {
      const changes = captured.map(({ table, ddl }, index) => {
        const last = !include.data && index === captured.length - 1;
        return factory.schemaChange(position(last ? 'last' : 'true'), table.database!, ddl ?? null, [
          { type: 'CREATE', database: table.database!, name: table.name!, table },
        ], last ? offset(true) : running);
      });
      await emit(changes, 0);
    }

    // One row is held back, because only the next one shows whether it was the last of its table or of the snapshot.
    let held: { readonly table: SchemaChangeTable; readonly row: BinlogRow; marker: SnapshotMarker } | null = null;
    let marker: SnapshotMarker = 'first';
    let batch: SourceRecord[] = [];
    let bytes = 0;
    const release = (sourceOffset: SourceOffset): void => {
      batch.push(...factory.rowChange(factory.context(held!.table), 'r', null, held!.row, position(held!.marker), 0, sourceOffset));
    };
    if (include.data) {
      for (const { table } of captured) {
        if (this.options.snapshotInclude !== null && !matchesAny(this.options.snapshotInclude, `${table.database}.${table.name}`)) continue;
        for await (const row of this.rows(connection, table)) {
          this.signal.throwIfAborted();
          if (held !== null) release(running);
          held = { table, row, marker };
          marker = 'true';
          bytes += rowBytes(row);
          if (batch.length >= this.options.snapshotFetchSize || bytes >= MAX_BATCH_BYTES) {
            await emit(batch, bytes);
            batch = [];
            bytes = 0;
          }
        }
        // An empty table leaves the marker of the row before it alone, and Debezium keeps `first` on a one-row table.
        if (marker === 'true') {
          marker = 'first_in_data_collection';
          if (held !== null && held.marker !== 'first') held.marker = 'last_in_data_collection';
        }
      }
    }
    this.signal.throwIfAborted();
    await connection.query('COMMIT');
    await this.unlockWrites(connection);
    await this.close();
    if (held !== null) {
      held.marker = 'last';
      release(offset(true));
    }
    await emit(batch, bytes);
  }

  private rows(connection: BinlogConnection, table: SchemaChangeTable): AsyncIterable<BinlogRow> {
    const override = this.options.snapshotSelectStatementOverrides.get(`${table.database}.${table.name}`);
    // The promise wrapper cannot stream, so this uses the connection underneath it.
    const raw = (connection as unknown as { readonly connection: CallbackConnection }).connection;
    const query = override === undefined
      ? raw.query(`SELECT ${selectList(table)} FROM ${quoteTable(table as { database: string; name: string })}`)
      : raw.query({
        sql: override,
        typeCast: (field, next) => field.type === 'GEOMETRY' ? field.buffer() : next(),
      });
    return query.stream({ highWaterMark: 256 }) as AsyncIterable<RowDataPacket>;
  }

  /** Ends the snapshot; reading that is still in progress fails. */
  async close(): Promise<void> {
    const connection = this.connection;
    this.connection = null;
    if (connection === null || this.closed) return;
    this.closed = true;
    // Dropping the connection also ends its transaction and lock, without waiting for rows still on the way.
    connection.destroy();
  }
}

/**
 * Lists the columns explicitly, which includes invisible ones, in a form that keeps their exact value: MySQL prints FLOAT
 * columns with six digits only, and mysql2 parses geometry values into objects without their SRID and type.
 */
export function selectList(table: SchemaChangeTable): string {
  return table.columns.map((column) => {
    const name = quoteIdentifier(column.name);
    if (column.typeName === 'float') return `${name} * 1e0 AS ${name}`;
    if (isGeometryColumn(column)) return `CAST(${name} AS BINARY) AS ${name}`;
    return name;
  }).join(', ');
}

export function rowBytes(row: BinlogRow): number {
  let bytes = 0;
  for (const value of Object.values(row)) {
    if (typeof value === 'string' || Buffer.isBuffer(value)) bytes += value.length;
    else bytes += 8;
  }
  return bytes;
}
