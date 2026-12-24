import type { createConnection } from 'mysql2/promise';
import type { ConnectionOptions, RowDataPacket } from 'mysql2';
import type { SourceOffset } from '../connect/connector.js';
import { serverLacksTls } from '../core/mysql-tls.js';
import { ConnectDataError } from '../connect/data.js';
import type { SchemaChangeTable } from '../connect/schema-change.js';
import { optionalDependency } from '../core/optional-dependency.js';
import type { BinlogTableName } from './ddl.js';
import { SYSTEM_DATABASES, type NormalizedBinlogOptions } from './options.js';
import { binlogColumn } from './table-schema.js';

const optionalMysql2Promise = optionalDependency<typeof import('mysql2/promise')>('mysql2/promise');

export type BinlogConnection = Awaited<ReturnType<typeof createConnection>>;

export interface BinlogCoordinates {
  readonly filename: string;
  readonly position: number;
  /** The GTIDs executed at that position, when the server can resume from them. */
  readonly gtids: string | null;
}

export interface BinlogServerState {
  readonly serverId: number;
  /** Whether the server still has the binlog the saved offset points to; null when it does not tell. */
  readonly savedPositionAvailable: boolean | null;
  /** Whether the server can stream from a set of executed GTIDs. */
  readonly resumesFromGtids: boolean;
  readonly charset: string;
  readonly lowerCaseNames: boolean;
  readonly explicitTimestampDefaults: boolean;
  readonly databaseCharsets: ReadonlyMap<string, string>;
}

/** A table definition read from the server, with its DDL when that was asked for. */
export interface CapturedTable {
  readonly table: SchemaChangeTable;
  readonly ddl?: string;
}

/** Opens a connection whose sessions return timestamps in UTC. */
export async function openBinlogConnection(options: ConnectionOptions): Promise<BinlogConnection> {
  const connection = await optionalMysql2Promise.createConnection(options);
  try {
    await connection.query("SET SESSION time_zone = '+00:00'");
    return connection;
  } catch (error) {
    connection.destroy();
    throw error;
  }
}

/** Drops TLS from the connection options where it was only preferred and the server does not offer it. */
export async function negotiateTls(options: NormalizedBinlogOptions): Promise<NormalizedBinlogOptions> {
  if (!options.preferTls || options.connection.ssl === undefined) return options;
  try {
    (await openBinlogConnection(options.connection)).destroy();
    return options;
  } catch (error) {
    if (!serverLacksTls(error)) throw error;
    const { ssl: _ssl, ...connection } = options.connection;
    return Object.freeze({ ...options, connection: Object.freeze(connection) });
  }
}

export async function inspectServer(
  options: NormalizedBinlogOptions,
  previousOffset: SourceOffset | null,
): Promise<BinlogServerState> {
  const connection = await openBinlogConnection(options.connection);
  try {
    const [variableRows] = await connection.query<RowDataPacket[]>('SHOW GLOBAL VARIABLES');
    const variables = new Map(variableRows.map((row) => [String(row.Variable_name).toLowerCase(), String(row.Value)]));
    if ((variables.get('log_bin') ?? '').toLowerCase() !== 'on') {
      throw new ConnectDataError('The MySQL binary log is disabled; enable log_bin before starting capture');
    }
    if ((variables.get('binlog_format') ?? 'ROW').toUpperCase() !== 'ROW') {
      throw new ConnectDataError('binlog_format must be ROW for Debezium change event capture');
    }
    if ((variables.get('binlog_row_image') ?? 'FULL').toUpperCase() !== 'FULL') {
      throw new ConnectDataError('binlog_row_image must be FULL for this connector implementation');
    }
    if (options.binlogMetadataBasedSchema && (variables.get('binlog_row_metadata') ?? '').toUpperCase() !== 'FULL') {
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
    // MariaDB has no gtid_mode: its GTIDs are always on.
    const resumesFromGtids = (variables.get('gtid_mode') ?? (variables.has('gtid_domain_id') ? 'ON' : 'OFF')).toUpperCase() === 'ON';
    const [databaseRows] = await connection.query<RowDataPacket[]>(
      'SELECT SCHEMA_NAME AS name, DEFAULT_CHARACTER_SET_NAME AS charset FROM INFORMATION_SCHEMA.SCHEMATA',
    );
    return {
      serverId,
      savedPositionAvailable: previousOffset === null ? null : await isBinlogPositionAvailable(connection, previousOffset, resumesFromGtids),
      resumesFromGtids,
      charset: variables.get('character_set_server') ?? 'utf8mb4',
      lowerCaseNames: variables.get('lower_case_table_names') === '1',
      explicitTimestampDefaults: /^(?:on|1)$/i.test(variables.get('explicit_defaults_for_timestamp') ?? 'ON'),
      databaseCharsets: new Map(databaseRows.map((row) => [String(row.name), String(row.charset)])),
    };
  } finally {
    await connection.end().catch(() => undefined);
  }
}

async function isBinlogPositionAvailable(
  connection: BinlogConnection,
  offset: SourceOffset,
  resumesFromGtids: boolean,
): Promise<boolean | null> {
  const gtids = offset.gtids;
  if (resumesFromGtids && typeof gtids === 'string' && gtids.length > 0) {
    try {
      const [rows] = await connection.query<RowDataPacket[]>(
        'SELECT GTID_SUBSET(@@GLOBAL.gtid_purged, ?) AS resumable',
        [gtids],
      );
      const result: unknown = rows[0]?.resumable;
      if (result !== undefined && result !== null) return Number(result) === 1;
    } catch {
      // MariaDB and servers with restricted GTID inspection can still be checked by binlog filename.
    }
  }

  const filename = offset.file;
  if (typeof filename !== 'string' || filename.length === 0) return false;
  const position = Number(offset.pos ?? NaN);
  if (!Number.isSafeInteger(position) || position < 4) return false;
  try {
    const [rows] = await connection.query<RowDataPacket[]>('SHOW BINARY LOGS');
    const savedFile = rows.find((row) => row.Log_name === filename);
    if (savedFile === undefined) return false;
    const size = Number(savedFile.File_size);
    return !Number.isSafeInteger(size) || size >= position;
  } catch {
    return null;
  }
}

export async function readBinlogCoordinates(connection: BinlogConnection): Promise<BinlogCoordinates> {
  let rows: RowDataPacket[];
  try {
    [rows] = await connection.query<RowDataPacket[]>('SHOW BINARY LOG STATUS');
  } catch {
    [rows] = await connection.query<RowDataPacket[]>('SHOW MASTER STATUS');
  }
  const status = rows[0];
  if (status === undefined || typeof status.File !== 'string' || status.File.length === 0) {
    throw new ConnectDataError('Could not read the binlog filename and position for the initial snapshot');
  }
  const position = Number(status.Position);
  if (!Number.isSafeInteger(position) || position < 4) {
    throw new ConnectDataError('The initial snapshot binlog position is invalid');
  }
  const gtids = typeof status.Executed_Gtid_Set === 'string' ? status.Executed_Gtid_Set.replace(/\s/g, '') : '';
  if (gtids.length === 0) return Object.freeze({ filename: status.File, position, gtids: null });
  const [modeRows] = await connection.query<RowDataPacket[]>('SELECT @@GLOBAL.gtid_mode AS mode');
  return Object.freeze({ filename: status.File, position, gtids: modeRows[0]?.mode === 'ON' ? gtids : null });
}

export interface ReadTablesOptions {
  readonly includeComments: boolean;
  /** Selects the tables whose CREATE TABLE statement is read as well. */
  readonly includeDdl?: (database: string, table: string) => boolean;
  readonly signal?: AbortSignal;
  /** Reads a single table. */
  readonly only?: BinlogTableName;
}

/** Reads the current definitions of the tables the predicate accepts. */
export async function readTables(
  connection: BinlogConnection,
  accepts: (database: string, table: string) => boolean,
  options: ReadTablesOptions,
): Promise<readonly CapturedTable[]> {
  const only = options.only;
  const filter = (prefix = ''): string => only === undefined
    ? `${prefix}TABLE_SCHEMA NOT IN (${[...SYSTEM_DATABASES].map((name) => `'${name}'`).join(', ')})`
    : `${prefix}TABLE_SCHEMA = ? AND ${prefix}TABLE_NAME = ?`;
  const values = only === undefined ? [] : [only.database, only.name];
  const [tableRows] = await connection.query<RowDataPacket[]>(
    'SELECT t.TABLE_SCHEMA, t.TABLE_NAME, t.TABLE_COMMENT, t.TABLE_COLLATION, VERSION() AS SERVER_VERSION ' +
    `FROM INFORMATION_SCHEMA.TABLES t WHERE t.TABLE_TYPE IN ('BASE TABLE', 'SYSTEM VERSIONED') AND ${filter('t.')} ` +
    'ORDER BY t.TABLE_SCHEMA, t.TABLE_NAME',
    values,
  );
  const [columnRows] = await connection.query<RowDataPacket[]>(
    'SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, COLUMN_DEFAULT, EXTRA, ' +
    'GENERATION_EXPRESSION, CHARACTER_SET_NAME, COLUMN_COMMENT ' +
    `FROM INFORMATION_SCHEMA.COLUMNS WHERE ${filter()} ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION`,
    values,
  );
  const [keyRows] = await connection.query<RowDataPacket[]>(
    'SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE ' +
    `WHERE CONSTRAINT_NAME = 'PRIMARY' AND ${filter()} ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION`,
    values,
  );
  const group = (rows: readonly RowDataPacket[]): Map<string, RowDataPacket[]> => {
    const groups = new Map<string, RowDataPacket[]>();
    for (const row of rows) {
      const key = `${row.TABLE_SCHEMA}\u0000${row.TABLE_NAME}`;
      const members = groups.get(key);
      if (members === undefined) groups.set(key, [row]);
      else members.push(row);
    }
    return groups;
  };
  const columnsByTable = group(columnRows);
  const keysByTable = group(keyRows);

  const tables: CapturedTable[] = [];
  for (const row of tableRows) {
    if (options.signal?.aborted) throw options.signal.reason;
    const database = String(row.TABLE_SCHEMA);
    const name = String(row.TABLE_NAME);
    if (!accepts(database, name)) continue;
    const key = `${database}\u0000${name}`;
    const columns = columnsByTable.get(key) ?? [];
    if (columns.length === 0) continue;
    const mariaDb = /mariadb/i.test(String(row.SERVER_VERSION));
    const table: SchemaChangeTable = Object.freeze({
      database,
      name,
      defaultCharsetName: String(row.TABLE_COLLATION ?? 'utf8mb4').split('_', 1)[0]!,
      primaryKeyColumnNames: Object.freeze((keysByTable.get(key) ?? []).map((entry) => String(entry.COLUMN_NAME))),
      columns: Object.freeze(columns.map((column, index) => binlogColumn({
        name: String(column.COLUMN_NAME),
        columnType: String(column.COLUMN_TYPE),
        charsetName: column.CHARACTER_SET_NAME ?? null,
        optional: column.IS_NULLABLE === 'YES',
        autoIncremented: /\bauto_increment\b/i.test(column.EXTRA),
        generated: (column.GENERATION_EXPRESSION ?? '').length > 0,
        comment: options.includeComments ? String(column.COLUMN_COMMENT) : null,
        defaultValueExpression: storedDefault(column, mariaDb),
      }, index + 1))),
      comment: options.includeComments ? String(row.TABLE_COMMENT) : null,
    });
    const ddl = options.includeDdl?.(database, name) ? await readTableDdl(connection, table) : undefined;
    tables.push(Object.freeze({ table, ...(ddl === undefined ? {} : { ddl }) }));
  }
  return Object.freeze(tables);
}

async function readTableDdl(connection: BinlogConnection, table: BinlogTableName): Promise<string | undefined> {
  const [rows] = await connection.query<RowDataPacket[]>(`SHOW CREATE TABLE ${quoteTable(table)}`);
  const statement: unknown = rows[0] === undefined ? undefined : Object.values(rows[0])[1];
  return typeof statement === 'string' ? statement : undefined;
}

/** Reads COLUMN_DEFAULT, keeping literals and CURRENT_TIMESTAMP and leaving out expressions, which have no fixed value. */
function storedDefault(column: RowDataPacket, mariaDb: boolean): string | null {
  const value: unknown = column.COLUMN_DEFAULT;
  if (typeof value !== 'string') return value === null || value === undefined ? null : String(value);
  const now = /^(?:current_timestamp|now|localtimestamp|localtime)(?:\((\d*)\))?$/i.exec(value);
  const currentTimestamp = now === null ? null : `CURRENT_TIMESTAMP${now[1] ? `(${now[1]})` : ''}`;
  if (mariaDb) {
    // MariaDB prints defaults as SQL: strings in quotes, NULL as a word.
    const literal = /^'((?:[^']|'')*)'$/s.exec(value)?.[1];
    if (literal !== undefined) return literal.replaceAll("''", "'");
    if (/^-?[\d.]+(?:e[+-]?\d+)?$/i.test(value) || /^b'[01]*'$/i.test(value)) return value;
    return currentTimestamp;
  }
  if (/\bDEFAULT_GENERATED\b/i.test(String(column.EXTRA))) return currentTimestamp;
  return /^(?:datetime|timestamp)\b/i.test(String(column.COLUMN_TYPE)) ? currentTimestamp ?? value : value;
}

const RETRYABLE_ERRORS = new Set([
  'ECONNABORTED', 'ECONNREFUSED', 'ECONNRESET', 'EHOSTUNREACH', 'ENETUNREACH', 'ENOTFOUND', 'EAI_AGAIN', 'EPIPE', 'ETIMEDOUT',
  'PROTOCOL_CONNECTION_LOST', 'PROTOCOL_ENQUEUE_AFTER_FATAL_ERROR', 'ER_SERVER_SHUTDOWN', 'ER_CONNECTION_KILLED',
  'ER_CON_COUNT_ERROR', 'ER_LOCK_WAIT_TIMEOUT', 'ER_LOCK_DEADLOCK',
]);

/** Reports whether an error comes from the connection or load of the server, so that trying again can help. */
export function isRetryableServerError(error: unknown): boolean {
  const seen = new Set<Error>();
  let current = error;
  while (current instanceof Error && !seen.has(current)) {
    seen.add(current);
    if ('code' in current && typeof current.code === 'string' && RETRYABLE_ERRORS.has(current.code)) return true;
    current = current.cause;
  }
  return false;
}

export function quoteIdentifier(identifier: string): string {
  return '`' + identifier.replace(/`/g, '``') + '`';
}

export function quoteTable(table: BinlogTableName): string {
  return `${quoteIdentifier(table.database)}.${quoteIdentifier(table.name)}`;
}
