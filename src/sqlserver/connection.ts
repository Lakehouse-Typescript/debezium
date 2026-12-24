import { optionalDependency } from '../core/optional-dependency.js';
import type sql from 'mssql';
import type { ConnectionPool, IResult, Request, Transaction } from 'mssql';
import { ConnectDataError } from '../connect/data.js';
import type { SqlServerSignalDataCollection } from './config.js';
import { Lsn } from './lsn.js';
import { TxLogPosition } from './tx-log-position.js';

const optionalMssql = optionalDependency<typeof import('mssql')>('mssql');
const DEFAULT_REQUEST_TIMEOUT_MS = 600_000;

export interface SqlServerCapturedColumn {
  readonly name: string;
  readonly typeName: string;
  readonly maxLength: number;
  readonly precision: number;
  readonly scale: number;
  readonly nullable: boolean;
  readonly computed: boolean;
  readonly keyOrdinal: number | null;
  readonly nativeType?: number;
  readonly identity?: boolean;
  readonly defaultValueExpression?: string | null;
  readonly comment?: string | null;
  readonly collation?: string | null;
  /** The source table no longer has this column, but its change table still does. */
  readonly dropped?: boolean;
}

export interface SqlServerCapturedTable {
  readonly database: string;
  readonly schema: string;
  readonly name: string;
  readonly captureInstance: string;
  readonly sourceObjectId: number;
  readonly columns: readonly SqlServerCapturedColumn[];
  readonly primaryKey: readonly string[];
  readonly comment?: string | null;
  readonly changeTableObjectId?: number;
  /** False when the capture instance omits part of the source table's primary key. */
  readonly primaryKeyComplete?: boolean;
}

export interface SqlServerCaptureInstanceState {
  readonly changeTableObjectId: number;
  readonly sourceObjectId: number;
  readonly captureInstance: string;
  readonly startLsn: Lsn;
  /** LSN of the last captured column type change, which SQL Server also applies to the change table. */
  readonly columnUpdateLsn: Lsn;
}

export interface SqlServerCdcChange {
  readonly table: SqlServerCapturedTable;
  readonly position: TxLogPosition;
  readonly timestamp: Date | string | null;
  readonly operation: number;
  readonly row: Readonly<Record<string, unknown>>;
}

interface CapturedColumnRow extends Record<string, unknown> {
  readonly schema_name: string;
  readonly table_name: string;
  readonly capture_instance: string;
  readonly source_object_id: number;
  readonly change_table_object_id: number;
  readonly column_name: string;
  readonly type_name: string | null;
  readonly max_length: number;
  readonly precision: number;
  readonly scale: number;
  readonly collation_name: string | null;
  readonly is_nullable: boolean | null;
  readonly is_computed: boolean | null;
  readonly is_dropped: boolean | number;
  readonly key_ordinal: number | null;
  readonly key_column_count: number;
  readonly native_type: number;
  readonly is_identity: boolean | null;
  readonly default_value_expression: string | null;
  readonly column_comment: string | null;
  readonly table_comment: string | null;
}

export class SqlServerConnection {
  private readonly pool: ConnectionPool;
  private connected = false;
  private closed = false;

  constructor(private readonly database: string, config: sql.config) {
    this.pool = new optionalMssql.ConnectionPool({
      ...config,
      ...(config.requestTimeout === undefined && config.options?.requestTimeout === undefined
        ? { requestTimeout: DEFAULT_REQUEST_TIMEOUT_MS }
        : {}),
      ...(config.options === undefined ? {} : { options: { ...config.options } }),
      ...(config.pool === undefined ? {} : { pool: { ...config.pool } }),
    });
    // The pool re-emits idle connection errors, and an EventEmitter without a listener would throw them.
    // The next request on the pool reports the same failure.
    this.pool.on('error', () => undefined);
  }

  async connect(): Promise<void> {
    if (this.closed) throw new ConnectDataError('SQL Server connection is closed');
    if (this.connected) return;
    await this.pool.connect();
    this.connected = true;
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    if (this.connected || this.pool.connecting) await this.pool.close();
    this.connected = false;
  }

  async beginTransaction(isolation: SqlServerIsolation, signal: AbortSignal): Promise<Transaction> {
    if (signal.aborted) throw signal.reason ?? new Error('SQL Server task stopped');
    const transaction = this.pool.transaction();
    await transaction.begin(optionalMssql.ISOLATION_LEVEL[isolationLevelKey[isolation]]);
    return transaction;
  }

  /** Commits a snapshot transaction. Its isolation level would otherwise stay on the pooled connection that streaming reuses. */
  async commitTransaction(transaction: Transaction): Promise<void> {
    // A batch, because the level that a statement with parameters sets ends with that statement.
    await transaction.request().batch('SET TRANSACTION ISOLATION LEVEL READ COMMITTED');
    await transaction.commit();
  }

  async hasCdc(signal?: AbortSignal): Promise<boolean> {
    const rows = await this.query<{ readonly enabled: boolean }>(
      'SELECT is_cdc_enabled AS enabled FROM sys.databases WHERE database_id = DB_ID()',
      [],
      undefined,
      signal,
    );
    if (rows[0] === undefined) throw new ConnectDataError(`Could not inspect CDC status for database ${this.database}`);
    return rows[0].enabled === true;
  }

  /** Returns the newest capture instance of every source table. */
  async readCapturedTables(signal?: AbortSignal): Promise<readonly SqlServerCapturedTable[]> {
    const newest = new Map<number, SqlServerCapturedTable>();
    for (const table of await this.readCaptureInstances(signal)) newest.set(table.sourceObjectId, table);
    return Object.freeze([...newest.values()]);
  }

  /** Returns every capture instance, ordered by table and then from the oldest to the newest instance. */
  async readCaptureInstances(signal?: AbortSignal): Promise<readonly SqlServerCapturedTable[]> {
    const facet = (name: string): string => `COALESCE(c.[${name}], cdc_column.[${name}])`;
    const rows = await this.query<CapturedColumnRow>(
      'SELECT s.name AS schema_name, t.name AS table_name, ct.capture_instance, ct.source_object_id,' +
      ' ct.object_id AS change_table_object_id, cc.column_name,' +
      ` COALESCE(base_type.name, ty.name) AS type_name, ${facet('system_type_id')} AS native_type,` +
      ` ${facet('max_length')} AS max_length, ${facet('precision')} AS [precision], ${facet('scale')} AS [scale],` +
      ` ${facet('collation_name')} AS collation_name,` +
      ' c.is_nullable, c.is_computed, c.is_identity, CASE WHEN c.column_id IS NULL THEN 1 ELSE 0 END AS is_dropped,' +
      ' pic.key_ordinal, (SELECT COUNT(*) FROM sys.index_columns AS pkc' +
      ' WHERE pkc.object_id = pk.object_id AND pkc.index_id = pk.index_id) AS key_column_count,' +
      ' dc.definition AS default_value_expression,' +
      ' CAST(cep.value AS nvarchar(max)) AS column_comment,' +
      ' CAST(tep.value AS nvarchar(max)) AS table_comment ' +
      'FROM cdc.change_tables AS ct ' +
      'INNER JOIN sys.tables AS t ON t.object_id = ct.source_object_id ' +
      'INNER JOIN sys.schemas AS s ON s.schema_id = t.schema_id ' +
      'INNER JOIN cdc.captured_columns AS cc ON cc.object_id = ct.object_id ' +
      'LEFT JOIN sys.columns AS cdc_column ON cdc_column.object_id = ct.object_id AND cdc_column.name = cc.column_name ' +
      'LEFT JOIN sys.columns AS c ON c.object_id = t.object_id AND c.name = cc.column_name ' +
      `LEFT JOIN sys.types AS ty ON ty.user_type_id = ${facet('user_type_id')} ` +
      `LEFT JOIN sys.types AS base_type ON base_type.user_type_id = ${facet('system_type_id')} ` +
      'LEFT JOIN sys.indexes AS pk ON pk.object_id = t.object_id AND pk.is_primary_key = 1 ' +
      'LEFT JOIN sys.index_columns AS pic ON pic.object_id = pk.object_id AND pic.index_id = pk.index_id AND pic.column_id = c.column_id ' +
      'LEFT JOIN sys.default_constraints AS dc ON dc.parent_object_id = c.object_id AND dc.parent_column_id = c.column_id ' +
      'LEFT JOIN sys.extended_properties AS cep ON cep.class = 1 AND cep.major_id = t.object_id AND cep.minor_id = c.column_id ' +
      "AND cep.name = N'MS_Description' " +
      'LEFT JOIN sys.extended_properties AS tep ON tep.class = 1 AND tep.major_id = t.object_id AND tep.minor_id = 0 ' +
      "AND tep.name = N'MS_Description' " +
      'ORDER BY s.name, t.name, ct.start_lsn, ct.create_date, ct.object_id, cc.column_id',
      [],
      undefined,
      signal,
    );
    const grouped = new Map<number, { first: CapturedColumnRow; columns: SqlServerCapturedColumn[] }>();
    for (const row of rows) {
      const key = Number(row.change_table_object_id);
      let table = grouped.get(key);
      if (table === undefined) {
        table = { first: row, columns: [] };
        grouped.set(key, table);
      }
      if (row.type_name === null) continue;
      table.columns.push(Object.freeze({
        name: row.column_name,
        typeName: row.type_name.toLowerCase(),
        maxLength: Number(row.max_length),
        precision: Number(row.precision),
        scale: Number(row.scale),
        nullable: row.is_nullable === null || Boolean(row.is_nullable),
        computed: Boolean(row.is_computed),
        keyOrdinal: row.key_ordinal === null ? null : Number(row.key_ordinal),
        nativeType: Number(row.native_type),
        identity: Boolean(row.is_identity),
        defaultValueExpression: row.default_value_expression,
        comment: row.column_comment,
        collation: row.collation_name,
        dropped: Boolean(row.is_dropped),
      }));
    }
    return Object.freeze([...grouped.values()].map(({ first, columns }) => {
      const primaryKey = columns.filter((column) => column.keyOrdinal !== null)
        .sort((left, right) => left.keyOrdinal! - right.keyOrdinal!)
        .map((column) => column.name);
      return Object.freeze({
        database: this.database,
        schema: first.schema_name,
        name: first.table_name,
        captureInstance: first.capture_instance,
        sourceObjectId: Number(first.source_object_id),
        columns: Object.freeze(columns),
        primaryKey: Object.freeze(primaryKey),
        comment: first.table_comment,
        changeTableObjectId: Number(first.change_table_object_id),
        primaryKeyComplete: primaryKey.length === Number(first.key_column_count),
      });
    }));
  }

  /** Returns the retention and schema state of every capture instance, from the oldest to the newest per table. */
  async readCaptureInstanceStates(signal?: AbortSignal): Promise<readonly SqlServerCaptureInstanceState[]> {
    const rows = await this.query<{
      readonly change_table_object_id: number;
      readonly source_object_id: number;
      readonly capture_instance: string;
      readonly start_lsn: Uint8Array | null;
      readonly column_update_lsn: Uint8Array | null;
    }>(
      'SELECT ct.object_id AS change_table_object_id, ct.source_object_id, ct.capture_instance, ct.start_lsn,' +
      ' (SELECT MAX(dh.ddl_lsn) FROM cdc.ddl_history AS dh' +
      ' WHERE dh.object_id = ct.object_id AND dh.required_column_update = 1) AS column_update_lsn ' +
      'FROM cdc.change_tables AS ct ' +
      'ORDER BY ct.source_object_id, ct.start_lsn, ct.create_date, ct.object_id',
      [],
      undefined,
      signal,
    );
    return Object.freeze(rows.map((row) => Object.freeze({
      changeTableObjectId: Number(row.change_table_object_id),
      sourceObjectId: Number(row.source_object_id),
      captureInstance: row.capture_instance,
      startLsn: Lsn.valueOf(row.start_lsn),
      columnUpdateLsn: Lsn.valueOf(row.column_update_lsn),
    })));
  }

  /**
   * Reports whether CDC cleanup may have removed changes after `lsn` that the capture instance recorded.
   * A capture instance created after `lsn` never had such changes.
   */
  async mayHaveLostChanges(changeTableObjectId: number, lsn: Lsn, signal?: AbortSignal): Promise<boolean> {
    const rows = await this.query<{
      readonly captured_at_lsn: number;
      readonly oldest_lsn: Uint8Array | null;
      readonly oldest_start_lsn: Uint8Array | null;
    }>(
      'SELECT CASE WHEN DATEADD(minute, 5, ct.create_date) <= ' +
      '(SELECT MAX(ltm.tran_end_time) FROM cdc.lsn_time_mapping AS ltm WHERE ltm.start_lsn <= @lsn) ' +
      'THEN 1 ELSE 0 END AS captured_at_lsn, ' +
      '(SELECT MIN(start_lsn) FROM cdc.lsn_time_mapping) AS oldest_lsn, ' +
      '(SELECT MIN(start_lsn) FROM cdc.change_tables) AS oldest_start_lsn ' +
      'FROM cdc.change_tables AS ct WHERE ct.object_id = @change_table_object_id',
      [
        { name: 'lsn', value: lsn.getBinary()! },
        { name: 'change_table_object_id', value: changeTableObjectId },
      ],
      undefined,
      signal,
    );
    const row = rows[0];
    if (row === undefined) return false;
    if (Number(row.captured_at_lsn) === 1) return true;
    const oldestLsn = Lsn.valueOf(row.oldest_lsn);
    const oldestStartLsn = Lsn.valueOf(row.oldest_start_lsn);
    return oldestLsn.isAvailable() && lsn.compareTo(oldestLsn) < 0 && lsn.compareTo(oldestStartLsn) < 0;
  }

  async readSnapshotPosition(signal?: AbortSignal, transaction?: Transaction): Promise<Lsn> {
    const rows = await this.query<{
      readonly max_lsn: Uint8Array | null;
      readonly max_start_lsn: Uint8Array | null;
    }>(
      'SELECT sys.fn_cdc_get_max_lsn() AS max_lsn, (SELECT MAX(start_lsn) FROM cdc.change_tables) AS max_start_lsn',
      [],
      transaction,
      signal,
    );
    const row = rows[0];
    if (row === undefined) throw new ConnectDataError('SQL Server did not return the snapshot LSN');
    const maxLsn = Lsn.valueOf(row.max_lsn);
    const maxStartLsn = Lsn.valueOf(row.max_start_lsn);
    return maxLsn.compareTo(maxStartLsn) >= 0 ? maxLsn : maxStartLsn;
  }

  async readMaxLsn(signal?: AbortSignal): Promise<Lsn> {
    const rows = await this.query<{ readonly max_lsn: Uint8Array | null }>(
      'SELECT sys.fn_cdc_get_max_lsn() AS max_lsn',
      [],
      undefined,
      signal,
    );
    const value = rows[0]?.max_lsn;
    if (value === undefined) throw new ConnectDataError('SQL Server did not return its current CDC LSN');
    return Lsn.valueOf(value);
  }

  async readToLsn(fromLsn: Lsn | null, maxTransactions: number, signal?: AbortSignal): Promise<Lsn> {
    if (maxTransactions === 0) return this.readMaxLsn(signal);
    const transactionLimit = fromLsn?.isAvailable() === true ? maxTransactions + 1 : maxTransactions;
    const lowerBound = fromLsn?.isAvailable() === true ? 'WHERE start_lsn >= @from_lsn AND tran_id <> 0x00' :
      'WHERE tran_id <> 0x00';
    const inputs: SqlServerInput[] = [{ name: 'transaction_limit', value: transactionLimit }];
    if (fromLsn?.isAvailable() === true) inputs.push({ name: 'from_lsn', value: fromLsn.getBinary()! });
    const rows = await this.query<{ readonly to_lsn: Uint8Array | null }>(
      'SELECT MAX(start_lsn) AS to_lsn FROM (' +
      'SELECT TOP (@transaction_limit) start_lsn FROM cdc.lsn_time_mapping WITH (NOLOCK) ' +
      `${lowerBound} ORDER BY start_lsn` +
      ') AS transaction_lsns',
      inputs,
      undefined,
      signal,
    );
    const value = rows[0]?.to_lsn;
    if (value === undefined) throw new ConnectDataError('SQL Server did not return a CDC transaction boundary');
    return Lsn.valueOf(value);
  }

  async incrementLsn(lsn: Lsn, signal?: AbortSignal): Promise<Lsn> {
    if (!lsn.isAvailable()) return Lsn.NULL;
    const rows = await this.query<{ readonly next_lsn: Uint8Array | null }>(
      'SELECT sys.fn_cdc_increment_lsn(@lsn) AS next_lsn',
      [{ name: 'lsn', value: lsn.getBinary()! }],
      undefined,
      signal,
    );
    const value = rows[0]?.next_lsn;
    if (value === undefined) throw new ConnectDataError(`Could not advance SQL Server LSN ${lsn}`);
    return Lsn.valueOf(value);
  }

  async readMinLsn(captureInstance: string, signal?: AbortSignal): Promise<Lsn> {
    const rows = await this.query<{ readonly min_lsn: Uint8Array | null }>(
      'SELECT sys.fn_cdc_get_min_lsn(@capture_instance) AS min_lsn',
      [{ name: 'capture_instance', value: captureInstance }],
      undefined,
      signal,
    );
    const value = rows[0]?.min_lsn;
    if (value === undefined) throw new ConnectDataError(`Could not read the CDC retention LSN for ${captureInstance}`);
    return Lsn.valueOf(value);
  }

  async readSnapshotPage(
    table: SqlServerCapturedTable,
    transaction: Transaction,
    signal: AbortSignal,
    fetchSize: number,
    lastKey: readonly unknown[] | null,
    offset: number,
    exclusiveLock = false,
  ): Promise<readonly Readonly<Record<string, unknown>>[]> {
    const selection = table.columns.map((column) => selectColumn(column, 'source_row')).join(', ');
    const tableName = `${quoteIdentifier(table.schema)}.${quoteIdentifier(table.name)}`;
    const lockHint = exclusiveLock ? ' WITH (TABLOCKX, HOLDLOCK)' : '';
    const orderBy = table.primaryKey.length === 0 ? ' ORDER BY (SELECT 1)' :
      ` ORDER BY ${table.primaryKey.map((name) => `source_row.${quoteIdentifier(name)}`).join(', ')}`;
    const inputs: SqlServerInput[] = [{ name: 'fetch_size', value: fetchSize }];
    let query: string;
    if (table.primaryKey.length === 0) {
      query = `SELECT ${selection} FROM ${tableName} AS source_row${lockHint}` +
        `${orderBy} OFFSET @offset ROWS FETCH NEXT @fetch_size ROWS ONLY`;
      inputs.push({ name: 'offset', value: offset });
    } else {
      const parameters = table.primaryKey.map((name, index) => keyParameter(table, name, `key_${index}`));
      const predicates = table.primaryKey.map((name, index) => {
        const prefix = table.primaryKey.slice(0, index).map((previousName, previousIndex) =>
          `source_row.${quoteIdentifier(previousName)} = ${parameters[previousIndex]}`);
        prefix.push(`source_row.${quoteIdentifier(name)} > ${parameters[index]}`);
        return `(${prefix.join(' AND ')})`;
      });
      const afterKey = lastKey === null ? '' : ` WHERE ${predicates.join(' OR ')}`;
      query = `SELECT TOP (@fetch_size) ${selection} FROM ${tableName} AS source_row${lockHint}` +
        `${afterKey}${orderBy}`;
      if (lastKey !== null) {
        for (const [index, value] of lastKey.entries()) inputs.push({ name: `key_${index}`, value });
      }
    }
    return this.query(
      query,
      inputs,
      transaction,
      signal,
    );
  }

  /** Reads a table that has no usable paging key with one statement, so that no row is skipped or repeated. */
  async *streamSnapshotRows(
    table: SqlServerCapturedTable,
    transaction: Transaction,
    signal: AbortSignal,
    fetchSize: number,
    exclusiveLock = false,
  ): AsyncGenerator<readonly Readonly<Record<string, unknown>>[], void, void> {
    if (!this.connected || this.closed) throw new ConnectDataError('SQL Server connection is not available');
    if (signal.aborted) throw signal.reason ?? new Error('SQL Server task stopped');
    const selection = table.columns.map((column) => selectColumn(column, 'source_row')).join(', ');
    const lockHint = exclusiveLock ? ' WITH (TABLOCKX, HOLDLOCK)' : '';
    const request = transaction.request();
    let rows: Readonly<Record<string, unknown>>[] = [];
    let failure: unknown = null;
    let finished = false;
    let wake: (() => void) | null = null;
    const notify = (): void => {
      wake?.();
      wake = null;
    };
    request.stream = true;
    request.on('row', (row: Record<string, unknown>) => {
      rows.push(Object.freeze(row));
      if (rows.length >= fetchSize) {
        request.pause();
        notify();
      }
    });
    request.on('error', (error: unknown) => {
      failure ??= error;
      notify();
    });
    const cancel = (): void => {
      request.cancel();
    };
    signal.addEventListener('abort', cancel, { once: true });
    const completion = request.query(
      `SELECT ${selection} FROM ${quoteIdentifier(table.schema)}.${quoteIdentifier(table.name)} AS source_row${lockHint}`,
    ).catch((error: unknown) => {
      failure ??= error;
    }).then(() => {
      finished = true;
      notify();
    });
    try {
      while (true) {
        while (failure === null && !finished && rows.length < fetchSize) {
          await new Promise<void>((resolve) => {
            wake = resolve;
          });
        }
        if (failure !== null) throw failure;
        if (rows.length > 0) {
          const page = Object.freeze(rows);
          rows = [];
          yield page;
          request.resume();
          continue;
        }
        if (finished) return;
      }
    } finally {
      signal.removeEventListener('abort', cancel);
      if (!finished) {
        request.cancel();
        await completion;
      }
    }
  }

  async readIncrementalSnapshotMaximumKey(
    table: SqlServerCapturedTable,
    keyColumns: readonly string[],
    additionalCondition: string,
    signal: AbortSignal,
    optionRecompile = false,
  ): Promise<readonly unknown[] | null> {
    const selection = keyColumns.map((name) => {
      const column = findColumn(table, name);
      if (column === undefined) throw new ConnectDataError(`SQL Server snapshot key column '${name}' is unavailable`);
      return selectColumn(column, 'source_row');
    }).join(', ');
    const order = keyColumns.map((name) => `source_row.${quoteIdentifier(name)} DESC`).join(', ');
    const where = additionalCondition.trim().length === 0 ? '' : ` WHERE (${additionalCondition})`;
    const recompile = optionRecompile ? ' OPTION(RECOMPILE)' : '';
    const query = `SELECT TOP (1) ${selection} FROM ${qualifiedTableName(table)} AS source_row${where} ORDER BY ${order}${recompile}`;
    const rows = await this.query<Record<string, unknown>>(query, [], undefined, signal);
    const row = rows[0];
    if (row === undefined) return null;
    return Object.freeze(keyColumns.map((name) => row[name]));
  }

  async readIncrementalSnapshotPage(
    table: SqlServerCapturedTable,
    keyColumns: readonly string[],
    additionalCondition: string,
    startKey: readonly unknown[] | null,
    maximumKey: readonly unknown[],
    fetchSize: number,
    signal: AbortSignal,
    optionRecompile = false,
  ): Promise<readonly Readonly<Record<string, unknown>>[]> {
    const selection = table.columns.map((column) => selectColumn(column, 'source_row')).join(', ');
    const range = buildSqlServerKeyRange(table, keyColumns, startKey, maximumKey);
    const conditions = [additionalCondition.trim().length === 0 ? null : `(${additionalCondition})`, range.sql]
      .filter((condition): condition is string => condition !== null);
    const recompile = optionRecompile ? ' OPTION(RECOMPILE)' : '';
    const query = `SELECT TOP (@fetch_size) ${selection} FROM ${qualifiedTableName(table)} AS source_row ` +
      `WHERE ${conditions.join(' AND ')} ORDER BY ${keyColumns.map((name) => `source_row.${quoteIdentifier(name)}`).join(', ')}` +
      recompile;
    const rows = await this.query<Record<string, unknown>>(query, [
      { name: 'fetch_size', value: fetchSize },
      ...range.inputs,
    ], undefined, signal);
    return Object.freeze(rows.map((row) => Object.freeze(row)));
  }

  async readIncrementalSnapshotRowCount(
    table: SqlServerCapturedTable,
    keyColumns: readonly string[],
    additionalCondition: string,
    maximumKey: readonly unknown[],
    signal: AbortSignal,
    optionRecompile = false,
  ): Promise<number | null> {
    const range = buildSqlServerKeyRange(table, keyColumns, null, maximumKey);
    const where = additionalCondition.trim().length === 0
      ? range.sql
      : `(${additionalCondition}) AND ${range.sql}`;
    const recompile = optionRecompile ? ' OPTION(RECOMPILE)' : '';
    const rows = await this.query<{ readonly total: number | string | bigint }>(
      `SELECT COUNT_BIG(1) AS total FROM ${qualifiedTableName(table)} AS source_row WHERE ${where}${recompile}`,
      range.inputs,
      undefined,
      signal,
    );
    const total = rows[0]?.total;
    const count = Number(total);
    return Number.isSafeInteger(count) && count >= 0 ? count : null;
  }

  async insertSignal(
    collection: SqlServerSignalDataCollection,
    id: string,
    type: string,
    data: string,
    signal: AbortSignal,
  ): Promise<void> {
    await this.query<Record<string, unknown>>(
      `INSERT INTO ${qualifiedSignalTable(collection)} ([id], [type], [data]) VALUES (@signal_id, @signal_type, @signal_data)`,
      [
        { name: 'signal_id', value: id },
        { name: 'signal_type', value: type },
        { name: 'signal_data', value: data },
      ],
      undefined,
      signal,
    );
  }

  async deleteSignal(collection: SqlServerSignalDataCollection, id: string, signal: AbortSignal): Promise<void> {
    await this.query<Record<string, unknown>>(
      `DELETE FROM ${qualifiedSignalTable(collection)} WHERE [id] = @signal_id`,
      [{ name: 'signal_id', value: id }],
      undefined,
      signal,
    );
  }

  async readChanges(
    table: SqlServerCapturedTable,
    fromLsn: Lsn,
    toLsn: Lsn,
    position: TxLogPosition | null,
    mode: SqlServerQueryMode,
    signal: AbortSignal,
    fetchSize = 0,
    stopLsn: Lsn | null = null,
  ): Promise<readonly SqlServerCdcChange[]> {
    if (!Number.isSafeInteger(fetchSize) || fetchSize < 0) {
      throw new ConnectDataError('SQL Server streaming fetch size must be a non-negative safe integer');
    }
    const changeTable = `${quoteIdentifier('cdc')}.${quoteIdentifier(table.captureInstance + '_CT')}`;
    const columns = table.columns.map((column) => selectColumn(column, 'cdc_data')).join(', ');
    const commandIdSource = 'cdc_data.[__$command_id]';
    const from = mode === 'direct'
      ? `FROM ${changeTable} AS cdc_data WITH (NOLOCK)`
      : `FROM ${quoteIdentifier('cdc')}.${quoteIdentifier('fn_cdc_get_all_changes_' + table.captureInstance)}(@from_lsn, @to_lsn, N'all update old') AS cdc_data`;
    const timeJoin = ` LEFT JOIN ${quoteIdentifier('cdc')}.${quoteIdentifier('lsn_time_mapping')} AS ltm WITH (NOLOCK) ` +
      'ON ltm.start_lsn = cdc_data.[__$start_lsn]';
    const tieBreaker = table.primaryKey.length === 0 ? '' : ', ' +
      table.primaryKey.map((name) => `cdc_data.${quoteIdentifier(name)}`).join(', ');
    const startBound = position === null
      ? 'cdc_data.[__$start_lsn] >= @from_lsn'
      : mode === 'direct' && position.commandId !== null
        ? 'cdc_data.[__$start_lsn] >= @from_lsn AND (' +
          'cdc_data.[__$start_lsn] > @commit_lsn OR (' +
          'cdc_data.[__$start_lsn] = @commit_lsn AND (' +
          'cdc_data.[__$command_id] > @command_id OR (' +
          'cdc_data.[__$command_id] = @command_id AND (' +
          'cdc_data.[__$seqval] > @change_lsn OR (' +
          'cdc_data.[__$seqval] = @change_lsn AND cdc_data.[__$operation] > @operation' +
          '))))))'
        : 'cdc_data.[__$start_lsn] >= @from_lsn AND (' +
          'cdc_data.[__$start_lsn] > @commit_lsn OR (' +
          'cdc_data.[__$start_lsn] = @commit_lsn AND (' +
          'cdc_data.[__$seqval] > @change_lsn OR (' +
          'cdc_data.[__$seqval] = @change_lsn AND cdc_data.[__$operation] > @operation' +
          '))))';
    const commandIdProjection = mode === 'direct'
      ? 'cdc_data.[__$command_id] AS [__$command_id]'
      : 'CAST(NULL AS INT) AS [__$command_id]';
    const commandIdOrder = mode === 'direct' ? `${commandIdSource}, ` : '';
    const top = fetchSize === 0 ? '' : `TOP (${fetchSize}) `;
    const stopBound = stopLsn === null ? '' : ' AND cdc_data.[__$start_lsn] < @stop_lsn';
    const query = `SELECT ${top}cdc_data.[__$start_lsn] AS [__$start_lsn], cdc_data.[__$seqval] AS [__$seqval], ` +
      `cdc_data.[__$operation] AS [__$operation], ${commandIdProjection}, ` +
      'TODATETIMEOFFSET(ltm.tran_end_time, DATEPART(TZOFFSET, SYSDATETIMEOFFSET())) AS [__$tran_end_time], ' +
      `${columns} ${from}${timeJoin} WHERE ${startBound} AND cdc_data.[__$start_lsn] <= @to_lsn${stopBound} ` +
      `ORDER BY cdc_data.[__$start_lsn], ${commandIdOrder}cdc_data.[__$seqval], cdc_data.[__$operation]${tieBreaker}`;
    const inputs: readonly SqlServerInput[] = Object.freeze([
      { name: 'from_lsn', value: fromLsn.getBinary()! },
      { name: 'to_lsn', value: toLsn.getBinary()! },
      ...(stopLsn === null ? [] : [{ name: 'stop_lsn', value: stopLsn.getBinary()! }]),
      ...(position === null ? [] : [
        { name: 'commit_lsn', value: position.commitLsn.getBinary()! },
        { name: 'change_lsn', value: position.inTxLsn.isAvailable() ? position.inTxLsn.getBinary()! : Lsn.ZERO.getBinary()! },
        { name: 'operation', value: position.operation },
        ...(mode === 'direct' && position.commandId !== null
          ? [{ name: 'command_id', value: position.commandId }]
          : []),
      ]),
    ]);
    const rows = await this.query<Record<string, unknown>>(query, inputs, undefined, signal);
    return Object.freeze(rows.map((row) => {
      const startLsn = Lsn.valueOf(asBytes(row.__$start_lsn, 'start_lsn'));
      const seqval = Lsn.valueOf(asBytes(row.__$seqval, 'seqval'));
      const operation = Number(row.__$operation);
      const commandId = row.__$command_id === null || row.__$command_id === undefined ? null : Number(row.__$command_id);
      const timestamp = row.__$tran_end_time;
      const position = TxLogPosition.valueOf(startLsn, seqval, operation, commandId);
      const values: Record<string, unknown> = {};
      for (const column of table.columns) values[column.name] = row[column.name];
      return Object.freeze({
        table,
        position,
        timestamp: timestamp instanceof Date || typeof timestamp === 'string' ? timestamp : null,
        operation,
        row: Object.freeze(values),
      });
    }));
  }

  private async query<T extends Record<string, unknown>>(
    statement: string,
    inputs: readonly SqlServerInput[],
    transaction?: Transaction,
    signal?: AbortSignal,
  ): Promise<readonly T[]> {
    if (!this.connected || this.closed) throw new ConnectDataError('SQL Server connection is not available');
    if (signal?.aborted) throw signal.reason ?? new Error('SQL Server task stopped');
    const requestSource = transaction === undefined ? () => this.pool.request() : () => transaction.request();
    return runWithRequest(signal, requestSource, async (request) => {
      for (const input of inputs) request.input(input.name, input.value);
      const result: IResult<T> = await request.query<T>(statement);
      return Object.freeze([...(result.recordset ?? [])]);
    });
  }
}

export type SqlServerIsolation = 'snapshot' | 'repeatable_read' | 'read_committed' | 'read_uncommitted' | 'exclusive';
export type SqlServerQueryMode = 'direct' | 'function';

const isolationLevelKey: Readonly<Record<SqlServerIsolation, keyof typeof sql.ISOLATION_LEVEL>> = Object.freeze({
  snapshot: 'SNAPSHOT',
  repeatable_read: 'REPEATABLE_READ',
  read_committed: 'READ_COMMITTED',
  read_uncommitted: 'READ_UNCOMMITTED',
  exclusive: 'SERIALIZABLE',
});

interface SqlServerInput {
  readonly name: string;
  readonly value: unknown;
}

function selectColumn(column: SqlServerCapturedColumn, tableAlias: string): string {
  if (column.dropped === true && tableAlias === 'source_row') return `NULL AS ${quoteIdentifier(column.name)}`;
  const value = `${tableAlias}.${quoteIdentifier(column.name)}`;
  const type = column.typeName;
  const exactText = /^(decimal|numeric|money|smallmoney|date|time|datetime|datetime2|smalldatetime|datetimeoffset)$/.test(type);
  const expression = exactText
    ? `CONVERT(varchar(100), ${value}, 126)`
    : type === 'geometry' || type === 'geography'
      ? `CAST(${value} AS varbinary(max))`
      : value;
  return `${expression} AS ${quoteIdentifier(column.name)}`;
}

function quoteIdentifier(value: string): string {
  return `[${value.replaceAll(']', ']]')}]`;
}

function qualifiedTableName(table: SqlServerCapturedTable): string {
  return `${quoteIdentifier(table.database)}.${quoteIdentifier(table.schema)}.${quoteIdentifier(table.name)}`;
}

function qualifiedSignalTable(collection: SqlServerSignalDataCollection): string {
  return `${quoteIdentifier(collection.database)}.${quoteIdentifier(collection.schema)}.${quoteIdentifier(collection.table)}`;
}

function findColumn(table: SqlServerCapturedTable, name: string): SqlServerCapturedColumn | undefined {
  return table.columns.find((candidate) => candidate.name === name) ??
    table.columns.find((candidate) => candidate.name.toLowerCase() === name.toLowerCase());
}

/**
 * The driver sends strings as nvarchar. Comparing a varchar column of a SQL collation with one uses the Unicode sort
 * rules, which order hyphens and apostrophes differently from the column's own order.
 */
function keyParameter(table: SqlServerCapturedTable, columnName: string, parameterName: string): string {
  const column = findColumn(table, columnName);
  if (column?.typeName === 'hierarchyid') return `CAST(@${parameterName} AS hierarchyid)`;
  if ((column?.typeName === 'varchar' || column?.typeName === 'char') && /^\w+$/.test(column.collation ?? '')) {
    const length = column.maxLength === -1 ? 'max' : column.maxLength;
    return `CAST(@${parameterName} COLLATE ${column.collation} AS varchar(${length}))`;
  }
  return `@${parameterName}`;
}

function buildSqlServerKeyRange(
  table: SqlServerCapturedTable,
  keyColumns: readonly string[],
  startKey: readonly unknown[] | null,
  maximumKey: readonly unknown[],
): { readonly sql: string; readonly inputs: readonly SqlServerInput[] } {
  if (keyColumns.length === 0) throw new ConnectDataError('SQL Server incremental snapshots require a primary or surrogate key');
  if (maximumKey.length !== keyColumns.length || startKey !== null && startKey.length !== keyColumns.length) {
    throw new ConnectDataError('SQL Server incremental snapshot key has the wrong number of values');
  }
  const inputs: SqlServerInput[] = [];
  const keyExpression = (name: string): string => `source_row.${quoteIdentifier(name)}`;
  const maximumParameters = keyColumns.map((name, index) => keyParameter(table, name, `maximum_${index}`));
  const maximum = keyColumns.map((name, index) => {
    inputs.push({ name: `maximum_${index}`, value: maximumKey[index] });
    const equalPrefix = keyColumns.slice(0, index).map((prefixName, prefixIndex) =>
      `${keyExpression(prefixName)} = ${maximumParameters[prefixIndex]}`);
    equalPrefix.push(`${keyExpression(name)} < ${maximumParameters[index]}`);
    return `(${equalPrefix.join(' AND ')})`;
  });
  const allEqual = keyColumns.map((name, index) => `${keyExpression(name)} = ${maximumParameters[index]}`);
  maximum.push(`(${allEqual.join(' AND ')})`);
  const conditions = [`(${maximum.join(' OR ')})`];
  if (startKey !== null) {
    const startParameters = keyColumns.map((name, index) => keyParameter(table, name, `start_${index}`));
    const after = keyColumns.map((name, index) => {
      inputs.push({ name: `start_${index}`, value: startKey[index] });
      const equalPrefix = keyColumns.slice(0, index).map((prefixName, prefixIndex) =>
        `${keyExpression(prefixName)} = ${startParameters[prefixIndex]}`);
      equalPrefix.push(`${keyExpression(name)} > ${startParameters[index]}`);
      return `(${equalPrefix.join(' AND ')})`;
    });
    conditions.push(`(${after.join(' OR ')})`);
  }
  return Object.freeze({ sql: conditions.join(' AND '), inputs: Object.freeze(inputs) });
}

function asBytes(value: unknown, name: string): Uint8Array {
  if (value instanceof Uint8Array) return value;
  throw new ConnectDataError(`SQL Server CDC row is missing its ${name} binary value`);
}

const TRANSIENT_ERROR_CODES = new Set([
  'ECONNABORTED', 'ECONNCLOSED', 'ECONNREFUSED', 'ECONNRESET', 'EAI_AGAIN', 'EHOSTUNREACH', 'EINSTLOOKUP', 'ENETUNREACH',
  'ENOTFOUND', 'ENOTOPEN', 'EPIPE', 'ESOCKET', 'ETIMEDOUT', 'ETIMEOUT',
]);
/** Server errors that end once a failover, restart, deadlock or resource shortage is over. */
const TRANSIENT_ERROR_NUMBERS = new Set([
  596, 601, 617, 669, 701, 921, 922, 976, 978, 983, 1204, 1205, 1222, 3960, 4060, 6005, 8645, 8651, 10928, 10929, 17142,
  18401, 40197, 40501, 40613, 49918, 49919, 49920,
]);

/** Reports whether repeating the operation on a new connection can succeed. */
export function isTransientSqlServerError(error: unknown): boolean {
  const pending: unknown[] = [error];
  const seen = new Set<unknown>();
  while (pending.length > 0) {
    const current = pending.pop();
    if (!(current instanceof Error) || seen.has(current)) continue;
    seen.add(current);
    const { code, number, originalError } = current as Error & {
      readonly code?: unknown;
      readonly number?: unknown;
      readonly originalError?: unknown;
    };
    if (typeof code === 'string' && TRANSIENT_ERROR_CODES.has(code.toUpperCase())) return true;
    if (typeof number === 'number' && TRANSIENT_ERROR_NUMBERS.has(number)) return true;
    if (current.name === 'TimeoutError') return true;
    // Disabling a capture instance, or cleaning it up, can overtake a query that was built from the previous metadata.
    if (number === 208 && /'cdc\./.test(current.message)) return true;
    if (number === 313 && /cdc\.fn_cdc_get_all_changes_/.test(current.message)) return true;
    if (code === 'ELOGIN' && /Cannot open database|script upgrade mode|not currently available/i.test(current.message)) return true;
    pending.push(originalError, current.cause);
  }
  return false;
}

async function runWithRequest<T>(
  signal: AbortSignal | undefined,
  requestSource: () => Request,
  run: (request: Request) => Promise<T>,
): Promise<T> {
  if (signal?.aborted) throw signal.reason ?? new Error('SQL Server task stopped');
  const request = requestSource();
  const cancel = (): void => {
    request.cancel();
  };
  signal?.addEventListener('abort', cancel, { once: true });
  try {
    return await run(request);
  } finally {
    signal?.removeEventListener('abort', cancel);
  }
}
