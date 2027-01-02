/// <reference lib="esnext.disposable" preserve="true" />
import { optionalDependency } from '../core/optional-dependency.js';

import type { BindParameters, Connection, ConnectionAttributes, ExecuteOptions, Metadata } from 'oracledb';
import { SourceError } from '../core/errors.js';
import type { NormalizedOracleConnectorOptions, OracleSignalDataCollection } from './config.js';
import { Scn } from './scn.js';
import {
  ORACLE_DATE_FORMAT,
  ORACLE_TIMESTAMP_FORMAT,
  ORACLE_TIMESTAMP_TZ_FORMAT,
  formatOracleDateTime,
  isOracleTemporalType,
  oracleBaseTypeName,
  parseOracleDateTime,
} from './temporal.js';

const optionalOracledb = optionalDependency<typeof import('oracledb')>('oracledb');

export interface OracleCapturedColumn {
  readonly name: string;
  readonly typeName: string;
  readonly precision: number | null;
  readonly scale: number | null;
  readonly nullable: boolean;
  readonly ordinal: number;
  readonly dataLength?: number | null;
  readonly charLength?: number | null;
  readonly identity?: boolean;
  readonly virtual?: boolean;
  readonly defaultValueExpression?: string | null;
  readonly comment?: string | null;
}

export interface OracleCapturedTable {
  readonly schema: string;
  readonly name: string;
  readonly columns: readonly OracleCapturedColumn[];
  readonly primaryKey: readonly string[];
  readonly comment?: string | null;
}

export interface OracleLogMinerChange {
  readonly scn: Scn;
  readonly startScn: Scn;
  readonly commitScn: Scn;
  readonly transactionId: string;
  readonly rowId: string | null;
  readonly operation: 1 | 2 | 3 | 5;
  readonly schema: string | null;
  readonly table: string | null;
  readonly sequence: Scn | null;
  readonly recordId: string;
  readonly timestamp: Date | string | null;
  readonly startTimestamp: Date | string | null;
  readonly commitTimestamp: Date | string | null;
  readonly redoSql: string | null;
  readonly username: string | null;
  readonly beforeRow?: Readonly<Record<string, unknown>> | null;
  readonly afterRow?: Readonly<Record<string, unknown>> | null;
  readonly scnIndex?: bigint;
  /** True when this record undoes an earlier change of the same transaction. */
  readonly rollback?: boolean;
}

export interface OracleTransactionStart {
  readonly transactionId: string;
  readonly startScn: Scn;
}

export interface OracleSnapshotState {
  readonly scn: Scn;
  readonly pendingTransactions: ReadonlyMap<string, Scn>;
  /** The lowest SCN at which a transaction that commits after `scn` can have started. */
  readonly resumeScn: Scn;
}

interface RawOracleRow extends Record<string, unknown> {}

interface OracleLogFile {
  readonly TYPE: string;
  readonly NAME: string | null;
  readonly THREAD_ID: string;
  readonly SEQUENCE_ID: string;
}

export class OracleConnection {
  private connection: Connection | null = null;
  private closed = false;

  constructor(private readonly options: NormalizedOracleConnectorOptions) {}

  async connect(): Promise<void> {
    if (this.closed) throw new SourceError('Oracle connection is closed');
    if (this.connection !== null) return;
    const attributes: ConnectionAttributes = {
      connectString: this.options.connection.connectString,
      ...(this.options.connection.user === undefined ? {} : { user: this.options.connection.user }),
      ...(this.options.connection.password === undefined ? {} : { password: this.options.connection.password }),
      ...(this.options.connection.configDir === undefined ? {} : { configDir: this.options.connection.configDir }),
      ...(this.options.connection.walletLocation === undefined ? {} : { walletLocation: this.options.connection.walletLocation }),
      ...(this.options.connection.walletPassword === undefined ? {} : { walletPassword: this.options.connection.walletPassword }),
      ...(this.options.connection.externalAuth === undefined ? {} : { externalAuth: this.options.connection.externalAuth }),
      ...(this.options.connection.connectionClass === undefined ? {} : { connectionClass: this.options.connection.connectionClass }),
      ...(this.options.connection.privilege === undefined ? {} : {
        privilege: optionalOracledb[this.options.connection.privilege],
      }),
      ...(this.options.connection.accessToken === undefined ? {} : {
        accessToken: this.options.connection.accessToken as unknown as ConnectionAttributes['accessToken'],
      }),
    };
    const connection = await optionalOracledb.getConnection(attributes);
    if (this.closed) {
      await connection.close({ drop: true });
      throw new SourceError('Oracle connection is closed');
    }
    this.connection = connection;
    await connection.execute("ALTER SESSION SET NLS_NUMERIC_CHARACTERS = '.,'", {}, { autoCommit: true });
    await connection.execute("ALTER SESSION SET NLS_DATE_FORMAT = 'SYYYY-MM-DD\"T\"HH24:MI:SS'", {}, { autoCommit: true });
    await connection.execute("ALTER SESSION SET NLS_TIMESTAMP_FORMAT = 'SYYYY-MM-DD\"T\"HH24:MI:SS.FF9'", {}, { autoCommit: true });
    await connection.execute("ALTER SESSION SET NLS_TIMESTAMP_TZ_FORMAT = 'SYYYY-MM-DD\"T\"HH24:MI:SS.FF9 TZH:TZM'", {}, { autoCommit: true });
    await connection.execute("ALTER SESSION SET TIME_ZONE = 'UTC'", {}, { autoCommit: true });
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    const connection = this.connection;
    this.connection = null;
    if (connection !== null) await connection.close({ drop: true });
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  /** Replaces a broken database session with a new one. */
  async reconnect(): Promise<void> {
    if (this.closed) throw new SourceError('Oracle connection is closed');
    const connection = this.connection;
    this.connection = null;
    await connection?.close({ drop: true }).catch(() => undefined);
    await this.connect();
  }

  async interrupt(): Promise<void> {
    await this.connection?.break().catch(() => undefined);
  }

  async readCurrentScn(signal?: AbortSignal): Promise<Scn> {
    const rows = await this.query<{ readonly CURRENT_SCN: string }>(
      "SELECT TO_CHAR(CURRENT_SCN, 'TM9') AS CURRENT_SCN FROM V$DATABASE",
      {},
      signal,
    );
    const value = rows[0]?.CURRENT_SCN;
    if (typeof value !== 'string') throw new SourceError('Oracle did not return the current system change number');
    return Scn.valueOf(value);
  }

  async readSnapshotState(signal?: AbortSignal): Promise<OracleSnapshotState> {
    if (this.options.transactionSnapshotBoundaryMode === 'skip') {
      const scn = await this.readCurrentScn(signal);
      return Object.freeze({ scn, pendingTransactions: new Map(), resumeScn: scn });
    }
    // A transaction still open at the snapshot SCN is either listed here or began after the first SCN was read.
    let resumeScn = await this.readCurrentScn(signal);
    const pendingTransactions = new Map<string, Scn>();
    for (const transaction of await this.readActiveTransactions(signal)) {
      pendingTransactions.set(transaction.transactionId, transaction.startScn);
      if (transaction.startScn.compareTo(resumeScn) < 0) resumeScn = transaction.startScn;
    }
    return Object.freeze({ scn: await this.readCurrentScn(signal), pendingTransactions, resumeScn });
  }

  /** Counts the instances that write redo. More than one means Real Application Clusters. */
  async readRedoThreadCount(signal?: AbortSignal): Promise<number> {
    const rows = await this.query<{ readonly THREADS: string }>(
      "SELECT TO_CHAR(COUNT(DISTINCT THREAD#)) AS THREADS FROM V$LOG WHERE STATUS = 'CURRENT'",
      {},
      signal,
    );
    return Number(rows[0]?.THREADS ?? 1);
  }

  async readActiveTransactions(signal?: AbortSignal): Promise<readonly OracleTransactionStart[]> {
    const rows = await this.query<{
      readonly TRANSACTION_ID: string;
      readonly START_SCN: string | null;
    }>(
      "SELECT RAWTOHEX(XID) AS TRANSACTION_ID, TO_CHAR(START_SCN, 'TM9') AS START_SCN FROM V$TRANSACTION",
      {},
      signal,
    );
    return Object.freeze(rows.flatMap((row) => typeof row.START_SCN === 'string' && row.START_SCN !== '0'
      ? [Object.freeze({ transactionId: row.TRANSACTION_ID, startScn: Scn.valueOf(row.START_SCN) })]
      : []));
  }

  async readDatabaseName(signal?: AbortSignal): Promise<string> {
    const rows = await this.query<{ readonly DATABASE_NAME: string }>(
      "SELECT SYS_CONTEXT('USERENV', 'CON_NAME') AS DATABASE_NAME FROM DUAL",
      {},
      signal,
    );
    const value = rows[0]?.DATABASE_NAME;
    if (typeof value !== 'string' || value.length === 0) throw new SourceError('Oracle did not return the current container name');
    return value;
  }

  async readFirstAvailableScn(signal?: AbortSignal): Promise<Scn> {
    const rows = await this.query<{ readonly FIRST_SCN: string | null }>(
      "SELECT TO_CHAR(MIN(FIRST_CHANGE#), 'TM9') AS FIRST_SCN FROM (" +
        `SELECT FIRST_CHANGE# FROM V$ARCHIVED_LOG WHERE ${AVAILABLE_ARCHIVED_LOG} ` +
        `UNION ALL SELECT FIRST_CHANGE# FROM V$LOG WHERE ${WRITTEN_ONLINE_LOG})`,
      {},
      signal,
    );
    const value = rows[0]?.FIRST_SCN;
    return typeof value === 'string' ? Scn.valueOf(value) : Scn.NULL;
  }

  async readTables(signal?: AbortSignal, includeUncaptured = false): Promise<readonly OracleCapturedTable[]> {
    const tableRows = await this.query<{
      readonly OWNER: string;
      readonly TABLE_NAME: string;
    }>(
      "SELECT OWNER, TABLE_NAME FROM ALL_TABLES WHERE TEMPORARY = 'N' AND NESTED = 'NO' " +
        "AND IOT_NAME IS NULL AND DROPPED = 'NO' ORDER BY OWNER, TABLE_NAME",
      {},
      signal,
    );
    const eligible = tableRows.filter((table) => includeUncaptured
      ? this.isSchemaHistoryTable(table.OWNER)
      : this.includesTable(table.OWNER, table.TABLE_NAME));
    if (eligible.length === 0) return Object.freeze([]);
    const columns = await this.query<{
      readonly OWNER: string;
      readonly TABLE_NAME: string;
      readonly COLUMN_NAME: string;
      readonly DATA_TYPE: string;
      readonly DATA_PRECISION: number | string | null;
      readonly DATA_SCALE: number | string | null;
      readonly DATA_LENGTH: number | string;
      readonly CHAR_LENGTH: number | string;
      readonly NULLABLE: string;
      readonly COLUMN_ID: number | string;
      readonly HIDDEN_COLUMN: string;
      readonly IDENTITY_COLUMN: string;
      readonly VIRTUAL_COLUMN: string;
      readonly DATA_DEFAULT: string | null;
      readonly COLUMN_COMMENT: string | null;
      readonly TABLE_COMMENT: string | null;
    }>(
      'SELECT c.OWNER, c.TABLE_NAME, c.COLUMN_NAME, c.DATA_TYPE, c.DATA_PRECISION, c.DATA_SCALE,' +
        ' c.DATA_LENGTH, c.CHAR_LENGTH, c.NULLABLE, c.COLUMN_ID, c.HIDDEN_COLUMN,' +
        ' c.IDENTITY_COLUMN, c.VIRTUAL_COLUMN, c.DATA_DEFAULT,' +
        ' cc.COMMENTS AS COLUMN_COMMENT, tc.COMMENTS AS TABLE_COMMENT ' +
        'FROM ALL_TAB_COLS c ' +
        'LEFT JOIN ALL_COL_COMMENTS cc ON cc.OWNER = c.OWNER AND cc.TABLE_NAME = c.TABLE_NAME AND cc.COLUMN_NAME = c.COLUMN_NAME ' +
        'LEFT JOIN ALL_TAB_COMMENTS tc ON tc.OWNER = c.OWNER AND tc.TABLE_NAME = c.TABLE_NAME ' +
        "WHERE c.HIDDEN_COLUMN = 'NO' ORDER BY c.OWNER, c.TABLE_NAME, c.COLUMN_ID",
      {},
      signal,
    );
    const primaryKeys = await this.query<{
      readonly OWNER: string;
      readonly TABLE_NAME: string;
      readonly COLUMN_NAME: string;
      readonly POSITION: number | string;
    }>(
      "SELECT c.OWNER, c.TABLE_NAME, c.COLUMN_NAME, c.POSITION FROM ALL_CONSTRAINTS k " +
        "INNER JOIN ALL_CONS_COLUMNS c ON c.OWNER = k.OWNER AND c.CONSTRAINT_NAME = k.CONSTRAINT_NAME AND c.TABLE_NAME = k.TABLE_NAME " +
        "WHERE k.CONSTRAINT_TYPE = 'P' ORDER BY c.OWNER, c.TABLE_NAME, c.POSITION",
      {},
      signal,
    );
    const allowedTables = new Set(eligible.map((table) => tableIdentity(table.OWNER, table.TABLE_NAME)));
    const grouped = new Map<string, OracleCapturedColumn[]>();
    const tableComments = new Map<string, string | null>();
    for (const column of columns) {
      const identity = tableIdentity(column.OWNER, column.TABLE_NAME);
      if (!allowedTables.has(identity)) continue;
      tableComments.set(identity, column.TABLE_COMMENT);
      const tableColumns = grouped.get(identity) ?? [];
      tableColumns.push(Object.freeze({
        name: column.COLUMN_NAME,
        typeName: column.DATA_TYPE.toUpperCase(),
        precision: nullableInteger(column.DATA_PRECISION),
        scale: nullableInteger(column.DATA_SCALE),
        nullable: column.NULLABLE === 'Y',
        ordinal: Number(column.COLUMN_ID),
        dataLength: Number(column.DATA_LENGTH),
        charLength: Number(column.CHAR_LENGTH),
        identity: column.IDENTITY_COLUMN === 'YES',
        virtual: column.VIRTUAL_COLUMN === 'YES',
        defaultValueExpression: column.DATA_DEFAULT,
        comment: column.COLUMN_COMMENT,
      }));
      grouped.set(identity, tableColumns);
    }
    const keys = new Map<string, string[]>();
    for (const column of primaryKeys) {
      const identity = tableIdentity(column.OWNER, column.TABLE_NAME);
      if (!allowedTables.has(identity)) continue;
      const keyColumns = keys.get(identity) ?? [];
      keyColumns.push(column.COLUMN_NAME);
      keys.set(identity, keyColumns);
    }
    return Object.freeze(eligible.flatMap((table) => {
      const identity = tableIdentity(table.OWNER, table.TABLE_NAME);
      const tableColumns = grouped.get(identity);
      if (tableColumns === undefined || tableColumns.length === 0) return [];
      return [Object.freeze({
        schema: table.OWNER,
        name: table.TABLE_NAME,
        columns: Object.freeze(tableColumns),
        primaryKey: Object.freeze(keys.get(identity) ?? []),
        comment: tableComments.get(identity) ?? null,
      })];
    }));
  }

  async readTableMetadataDdl(table: Pick<OracleCapturedTable, 'schema' | 'name'>, signal?: AbortSignal): Promise<string> {
    const transform = "DBMS_METADATA.SET_TRANSFORM_PARAM(DBMS_METADATA.SESSION_TRANSFORM, '";
    await this.execute(
      `BEGIN ${transform}STORAGE', FALSE); ${transform}SEGMENT_ATTRIBUTES', FALSE); ` +
        `${transform}SQLTERMINATOR', TRUE); END;`,
      {},
      signal,
    );
    try {
      const rows = await this.query<{ readonly TABLE_DDL: string | null }>(
        "SELECT DBMS_METADATA.GET_DDL('TABLE', :tableName, :schemaName) AS TABLE_DDL FROM DUAL",
        { tableName: table.name, schemaName: table.schema },
        signal,
      );
      const ddl = rows[0]?.TABLE_DDL;
      if (typeof ddl !== 'string' || ddl.length === 0) {
        throw new SourceError(`Oracle did not return DDL metadata for ${table.schema}.${table.name}`);
      }
      return ddl;
    } finally {
      await this.execute(
        "BEGIN DBMS_METADATA.SET_TRANSFORM_PARAM(DBMS_METADATA.SESSION_TRANSFORM, 'DEFAULT'); END;",
        {},
        signal,
      );
    }
  }

  async readSnapshotPage(
    table: OracleCapturedTable,
    snapshotScn: Scn,
    lastRowId: string | null,
    fetchSize: number,
    signal?: AbortSignal,
  ): Promise<readonly Readonly<Record<string, unknown>>[]> {
    const columns = table.columns.map((column) => selectColumn(column)).join(', ');
    const rowFilter = lastRowId === null ? '' : 'WHERE ROWID > CHARTOROWID(:last_row_id) ';
    const sql = `SELECT * FROM (SELECT ROWIDTOCHAR(ROWID) AS "__dbz_rowid", ${columns} ` +
      `FROM ${qualifiedName(table)} AS OF SCN TO_NUMBER(:snapshot_scn) ${rowFilter}ORDER BY ROWID) ` +
      'WHERE ROWNUM <= :fetch_size';
    const binds = {
      snapshot_scn: snapshotScn.toString(),
      fetch_size: fetchSize,
      ...(lastRowId === null ? {} : { last_row_id: lastRowId }),
    };
    return normalizeRows(table, await this.query(sql, binds, signal));
  }

  async readIncrementalSnapshotMaximumKey(
    table: OracleCapturedTable,
    keyColumns: readonly string[],
    additionalCondition: string,
    signal?: AbortSignal,
  ): Promise<readonly unknown[] | null> {
    const selection = keyColumns.map((name) => {
      const column = table.columns.find((candidate) => candidate.name === name);
      return column === undefined
        ? `${oracleIncrementalKeyExpression(name)} AS ${quoteIdentifier(name)}`
        : selectColumn(column, 'source_row.');
    }).join(', ');
    const order = keyColumns.map((name) => `${oracleIncrementalKeyExpression(name)} DESC`).join(', ');
    const where = additionalCondition.trim().length === 0 ? '' : ` WHERE (${additionalCondition})`;
    const rows = normalizeRows(table, await this.query<RawOracleRow>(
      `SELECT ${selection} FROM ${qualifiedName(table)} source_row${where} ORDER BY ${order} FETCH FIRST 1 ROWS ONLY`,
      {},
      signal,
      1,
    ));
    const row = rows[0];
    return row === undefined ? null : Object.freeze(keyColumns.map((name) => row[name]));
  }

  async readIncrementalSnapshotPage(
    table: OracleCapturedTable,
    keyColumns: readonly string[],
    additionalCondition: string,
    startKey: readonly unknown[] | null,
    maximumKey: readonly unknown[],
    fetchSize: number,
    signal?: AbortSignal,
  ): Promise<readonly Readonly<Record<string, unknown>>[]> {
    const physicalRowId = keyColumns.some((name) => name.toUpperCase() === 'ROWID');
    const selection = [
      ...(physicalRowId ? [`source_row.ROWID AS ${quoteIdentifier('ROWID')}`] : []),
      ...table.columns
        .filter((column) => !physicalRowId || column.name.toUpperCase() !== 'ROWID')
        .map((column) => selectColumn(column, 'source_row.')),
    ].join(', ');
    const range = buildOracleKeyRange(table, keyColumns, startKey, maximumKey);
    const conditions = [additionalCondition.trim().length === 0 ? null : `(${additionalCondition})`, range.sql]
      .filter((condition): condition is string => condition !== null);
    const rows = await this.query<RawOracleRow>(
      `SELECT ${selection} FROM ${qualifiedName(table)} source_row WHERE ${conditions.join(' AND ')} ` +
        `ORDER BY ${keyColumns.map(oracleIncrementalKeyExpression).join(', ')} FETCH NEXT :fetch_size ROWS ONLY`,
      { ...range.binds, fetch_size: fetchSize },
      signal,
    );
    return Object.freeze(normalizeRows(table, rows).map((row) => Object.freeze(row)));
  }

  async readIncrementalSnapshotRowCount(
    table: OracleCapturedTable,
    keyColumns: readonly string[],
    additionalCondition: string,
    maximumKey: readonly unknown[],
    signal?: AbortSignal,
  ): Promise<number | null> {
    const range = buildOracleKeyRange(table, keyColumns, null, maximumKey);
    const where = additionalCondition.trim().length === 0 ? range.sql : `(${additionalCondition}) AND ${range.sql}`;
    const rows = await this.query<{ readonly TOTAL: string | number | bigint }>(
      `SELECT COUNT(*) AS TOTAL FROM ${qualifiedName(table)} source_row WHERE ${where}`,
      range.binds as BindParameters,
      signal,
      1,
    );
    const count = Number(rows[0]?.TOTAL);
    return Number.isSafeInteger(count) && count >= 0 ? count : null;
  }

  async insertSignal(
    collection: OracleSignalDataCollection,
    id: string,
    type: string,
    data: string,
    signal?: AbortSignal,
  ): Promise<void> {
    await this.execute(
      `INSERT INTO ${qualifiedName({ schema: collection.schema, name: collection.table })} ` +
        `(${quoteIdentifier('id')}, ${quoteIdentifier('type')}, ${quoteIdentifier('data')}) ` +
        'VALUES (:signal_id, :signal_type, :signal_data)',
      { signal_id: id, signal_type: type, signal_data: data },
      signal,
    );
  }

  async deleteSignal(
    collection: OracleSignalDataCollection,
    id: string,
    signal?: AbortSignal,
  ): Promise<void> {
    await this.execute(
      `DELETE FROM ${qualifiedName({ schema: collection.schema, name: collection.table })} WHERE ${quoteIdentifier('id')} = :signal_id`,
      { signal_id: id },
      signal,
    );
  }

  async readRow(
    table: OracleCapturedTable,
    rowId: string,
    snapshotScn: Scn,
    signal?: AbortSignal,
  ): Promise<Readonly<Record<string, unknown>> | null> {
    const columns = table.columns.map((column) => selectColumn(column)).join(', ');
    const rows = await this.query(
      `SELECT ${columns} FROM ${qualifiedName(table)} AS OF SCN TO_NUMBER(:snapshot_scn) ` +
        'WHERE ROWID = CHARTOROWID(:row_id)',
      { snapshot_scn: snapshotScn.toString(), row_id: rowId },
      signal,
      1,
    );
    return normalizeRows(table, rows)[0] ?? null;
  }

  /**
   * Returns the changes of transactions that committed at or after `fromCommitScn`, in the order LogMiner
   * reports them: by commit, and by execution order within one transaction.
   */
  async readLogMinerChanges(
    miningStartScn: Scn,
    fromCommitScn: Scn,
    toScn: Scn,
    signal?: AbortSignal,
  ): Promise<readonly OracleLogMinerChange[]> {
    if (toScn.compareTo(miningStartScn) <= 0 || toScn.compareTo(fromCommitScn) < 0) return Object.freeze([]);
    const logFiles = await this.readLogFiles(miningStartScn, toScn, signal);
    if (logFiles.length === 0) {
      throw new SourceError(`Oracle has no redo logs available for SCNs ${miningStartScn} through ${toScn}`);
    }
    let started = false;
    try {
      for (const [index, fileName] of logFiles.entries()) {
        await this.execute(
          'BEGIN SYS.DBMS_LOGMNR.ADD_LOGFILE(LOGFILENAME => :file_name, OPTIONS => ' +
            (index === 0 ? 'SYS.DBMS_LOGMNR.NEW' : 'SYS.DBMS_LOGMNR.ADDFILE') + '); END;',
          { file_name: fileName },
          signal,
        );
      }
      await this.execute(
        'BEGIN SYS.DBMS_LOGMNR.START_LOGMNR(' +
          'STARTSCN => TO_NUMBER(:mining_start_scn), ENDSCN => TO_NUMBER(:end_scn), ' +
          'OPTIONS => SYS.DBMS_LOGMNR.DICT_FROM_ONLINE_CATALOG + SYS.DBMS_LOGMNR.COMMITTED_DATA_ONLY); END;',
        { mining_start_scn: miningStartScn.toString(), end_scn: toScn.toString() },
        signal,
      );
      started = true;
      const rows = await this.query<OracleLogMinerRow>(
        'SELECT TO_CHAR(SCN, \'TM9\') AS SCN, TO_CHAR(START_SCN, \'TM9\') AS START_SCN, ' +
          'TO_CHAR(COMMIT_SCN, \'TM9\') AS COMMIT_SCN, RAWTOHEX(XID) AS XID, ROW_ID, ' +
          'OPERATION_CODE, SEG_OWNER, TABLE_NAME, TO_CHAR(SSN, \'TM9\') AS SSN, RS_ID, ' +
          `${logMinerTimestamp('TIMESTAMP')}, ` +
          `${this.options.logMiningBufferTrackStartTimestamp ? `${logMinerTimestamp('START_TIMESTAMP')}, ` : ''}` +
          `${this.options.logMiningBufferTrackCommitTimestamp ? `${logMinerTimestamp('COMMIT_TIMESTAMP')}, ` : ''}` +
          'SQL_REDO, CSF, ROLLBACK, INFO, USERNAME ' +
          'FROM V$LOGMNR_CONTENTS WHERE SCN > TO_NUMBER(:mining_start_scn) ' +
          'AND SCN <= TO_NUMBER(:end_scn) ' +
          'AND NVL(COMMIT_SCN, SCN) >= TO_NUMBER(:from_commit_scn) AND NVL(COMMIT_SCN, SCN) <= TO_NUMBER(:end_scn) ' +
          'AND ((OPERATION_CODE IN (1, 2, 3) AND COMMIT_SCN IS NOT NULL) OR ' +
          "(OPERATION_CODE = 5 AND (INFO IS NULL OR INFO NOT LIKE 'INTERNAL DDL%')))",
        {
          mining_start_scn: miningStartScn.toString(),
          from_commit_scn: fromCommitScn.toString(),
          end_scn: toScn.toString(),
        },
        signal,
      );
      return joinLogMinerRows(rows);
    } finally {
      if (started) await this.execute('BEGIN SYS.DBMS_LOGMNR.END_LOGMNR; END;', {}, signal).catch(() => undefined);
    }
  }

  private async readLogFiles(fromScn: Scn, toScn: Scn, signal?: AbortSignal): Promise<readonly string[]> {
    const overlapsRange = 'FIRST_CHANGE# <= TO_NUMBER(:end_scn) AND NEXT_CHANGE# > TO_NUMBER(:start_scn)';
    const rows = await this.query<OracleLogFile & RawOracleRow>(
      `SELECT 'ARCHIVED' AS TYPE, CASE WHEN ${AVAILABLE_ARCHIVED_LOG} THEN NAME END AS NAME, ` +
        "TO_CHAR(THREAD#, 'TM9') AS THREAD_ID, TO_CHAR(SEQUENCE#, 'TM9') AS SEQUENCE_ID FROM V$ARCHIVED_LOG " +
        `WHERE ${CURRENT_INCARNATION_LOG} AND STANDBY_DEST = 'NO' AND ${overlapsRange} ` +
        "UNION ALL SELECT 'ONLINE' AS TYPE, MIN(lf.MEMBER) AS NAME, " +
        "TO_CHAR(l.THREAD#, 'TM9') AS THREAD_ID, TO_CHAR(l.SEQUENCE#, 'TM9') AS SEQUENCE_ID " +
        `FROM (SELECT GROUP#, THREAD#, SEQUENCE# FROM V$LOG WHERE ${WRITTEN_ONLINE_LOG} AND ${overlapsRange}) l ` +
        'INNER JOIN V$LOGFILE lf ON lf.GROUP# = l.GROUP# WHERE lf.MEMBER IS NOT NULL AND lf.STATUS IS NULL ' +
        'GROUP BY l.THREAD#, l.SEQUENCE#',
      { start_scn: fromScn.toString(), end_scn: toScn.toString() },
      signal,
    );
    return selectLogFiles(rows, fromScn, toScn);
  }

  private async query<T extends RawOracleRow>(
    sql: string,
    binds: BindParameters,
    signal?: AbortSignal,
    fetchArraySize?: number,
  ): Promise<readonly T[]> {
    const connection = this.requireConnection();
    const effectiveFetchArraySize = fetchArraySize ?? this.options.queryFetchSize;
    const options: ExecuteOptions = {
      outFormat: optionalOracledb.OUT_FORMAT_OBJECT,
      fetchTypeHandler: (metadata: Metadata<unknown>) => fetchType(metadata),
      ...(effectiveFetchArraySize === 0 ? {} : { fetchArraySize: effectiveFetchArraySize }),
    };
    const rows = await this.runWithSignal(
      signal,
      () => connection.execute<T>(sql, binds, options),
    );
    return Object.freeze(rows.rows ?? []);
  }

  private async execute(sql: string, binds: BindParameters, signal?: AbortSignal): Promise<void> {
    const connection = this.requireConnection();
    await this.runWithSignal(signal, () => connection.execute(sql, binds, { autoCommit: true }));
  }

  private async runWithSignal<T>(signal: AbortSignal | undefined, operation: () => Promise<T>): Promise<T> {
    if (signal?.aborted) throw signal.reason;
    const connection = this.requireConnection();
    const onAbort = (): void => { void connection.break().catch(() => undefined); };
    const timeoutMs = this.options.queryTimeoutMs;
    let timedOut = false;
    let timeout: NodeJS.Timeout | undefined;
    const timeoutError = (cause?: unknown): SourceError => new SourceError(
      `Oracle database operation exceeded database.query.timeout.ms=${timeoutMs}`,
      cause === undefined ? undefined : { cause },
    );
    if (timeoutMs > 0) {
      timeout = setTimeout(() => {
        timedOut = true;
        void connection.break().catch(() => undefined);
      }, timeoutMs);
    }
    signal?.addEventListener('abort', onAbort, { once: true });
    try {
      const result = await operation();
      if (timedOut) throw timeoutError();
      return result;
    } catch (error) {
      if (signal?.aborted) throw signal.reason;
      if (timedOut) throw timeoutError(error);
      throw error;
    } finally {
      if (timeout !== undefined) clearTimeout(timeout);
      signal?.removeEventListener('abort', onAbort);
    }
  }

  private requireConnection(): Connection {
    if (this.connection === null || this.closed) throw new SourceError('Oracle database connection is not open');
    return this.connection;
  }

  private includesTable(owner: string, table: string): boolean {
    const signal = this.options.signalDataCollection;
    if (signal !== null && signal.schema.toLowerCase() === owner.toLowerCase() &&
      signal.table.toLowerCase() === table.toLowerCase()) return true;
    const fullName = `${owner}.${table}`;
    if (SYSTEM_SCHEMAS.has(owner) || owner.startsWith('APEX_')) return false;
    if (this.options.schemaInclude !== null && !matches(this.options.schemaInclude, owner)) return false;
    if (this.options.schemaExclude !== null && matches(this.options.schemaExclude, owner)) return false;
    if (this.options.tableInclude !== null && !matches(this.options.tableInclude, fullName)) return false;
    return this.options.tableExclude === null || !matches(this.options.tableExclude, fullName);
  }

  isIncludedTable(owner: string, table: string): boolean {
    return this.includesTable(owner, table);
  }

  private isSchemaHistoryTable(owner: string): boolean {
    return !SYSTEM_SCHEMAS.has(owner) && !owner.startsWith('APEX_');
  }
}

interface OracleLogMinerRow extends RawOracleRow {
  readonly SCN: string;
  readonly START_SCN: string | null;
  readonly COMMIT_SCN: string | null;
  readonly XID: string | null;
  readonly ROW_ID: string | null;
  readonly OPERATION_CODE: number | string;
  readonly SEG_OWNER: string | null;
  readonly TABLE_NAME: string | null;
  readonly SSN: string | null;
  readonly RS_ID: string | null;
  readonly TIMESTAMP: string | null;
  readonly START_TIMESTAMP?: string | null;
  readonly COMMIT_TIMESTAMP?: string | null;
  readonly SQL_REDO: string | null;
  readonly CSF: number | string | null;
  readonly ROLLBACK: number | string | null;
  readonly INFO: string | null;
  readonly USERNAME: string | null;
}

const CURRENT_INCARNATION_LOG = 'RESETLOGS_CHANGE# = (SELECT RESETLOGS_CHANGE# FROM V$DATABASE)';
const AVAILABLE_ARCHIVED_LOG =
  `NAME IS NOT NULL AND ARCHIVED = 'YES' AND DELETED = 'NO' AND STATUS = 'A' AND STANDBY_DEST = 'NO' AND ${CURRENT_INCARNATION_LOG}`;
const WRITTEN_ONLINE_LOG = "STATUS NOT IN ('UNUSED', 'CLEARING', 'CLEARING_CURRENT')";

// LogMiner reports these DATE columns in the time zone of the database server.
function logMinerTimestamp(column: string): string {
  return `NVL2(${column}, TO_CHAR(${column}, '${ORACLE_DATE_FORMAT}') || TO_CHAR(SYSTIMESTAMP, 'TZH:TZM'), NULL) AS "${column}"`;
}

function joinLogMinerRows(rows: readonly OracleLogMinerRow[]): readonly OracleLogMinerChange[] {
  const changes: OracleLogMinerChange[] = [];
  let redoSql: string | null = null;
  let first: OracleLogMinerRow | null = null;
  for (const row of rows) {
    first ??= row;
    redoSql = row.SQL_REDO === null ? redoSql : (redoSql ?? '') + row.SQL_REDO;
    // CSF marks a statement that continues in the next row of the view.
    if (Number(row.CSF ?? 0) === 1) continue;
    const change = logMinerChange(first, redoSql);
    if (change !== null) changes.push(change);
    first = null;
    redoSql = null;
  }
  if (first !== null) throw new SourceError(`Oracle LogMiner returned an incomplete SQL_REDO statement at SCN ${first.SCN}`);
  return Object.freeze(changes);
}

function logMinerChange(row: OracleLogMinerRow, redoSql: string | null): OracleLogMinerChange | null {
  const operation = Number(row.OPERATION_CODE);
  if (operation !== 1 && operation !== 2 && operation !== 3 && operation !== 5) return null;
  return Object.freeze({
    scn: Scn.valueOf(row.SCN),
    startScn: Scn.valueOf(row.START_SCN),
    commitScn: Scn.valueOf(row.COMMIT_SCN ?? row.SCN),
    transactionId: row.XID ?? `${row.SCN}:DDL`,
    rowId: row.ROW_ID,
    operation,
    schema: row.SEG_OWNER,
    table: row.TABLE_NAME,
    sequence: row.SSN === null ? null : Scn.valueOf(row.SSN),
    recordId: row.RS_ID ?? '',
    timestamp: row.TIMESTAMP,
    startTimestamp: row.START_TIMESTAMP ?? null,
    commitTimestamp: row.COMMIT_TIMESTAMP ?? null,
    redoSql,
    username: row.USERNAME,
    rollback: Number(row.ROLLBACK ?? 0) === 1,
  });
}

/** Picks one file per redo log, because LogMiner rejects a second copy of the same log (ORA-01289). */
function selectLogFiles(rows: readonly OracleLogFile[], fromScn: Scn, toScn: Scn): readonly string[] {
  const threads = new Map<string, Map<bigint, OracleLogFile>>();
  for (const row of rows) {
    const logs = threads.get(row.THREAD_ID) ?? new Map<bigint, OracleLogFile>();
    threads.set(row.THREAD_ID, logs);
    const sequence = BigInt(row.SEQUENCE_ID);
    const existing = logs.get(sequence);
    if (existing === undefined || existing.NAME === null ||
      (row.NAME !== null && existing.TYPE === 'ONLINE' && row.TYPE === 'ARCHIVED')) logs.set(sequence, row);
  }
  const files: string[] = [];
  for (const [thread, logs] of threads) {
    let previous: bigint | null = null;
    for (const sequence of [...logs.keys()].sort((left, right) => left < right ? -1 : left > right ? 1 : 0)) {
      const name = logs.get(sequence)!.NAME;
      const missing = name === null ? sequence : previous !== null && sequence !== previous + 1n ? previous + 1n : null;
      if (missing !== null || name === null) {
        throw new SourceError(
          `Oracle redo log sequence ${missing} of thread ${thread} is no longer available, but SCNs ` +
            `${fromScn} through ${toScn} still have to be mined`,
        );
      }
      files.push(name);
      previous = sequence;
    }
  }
  return Object.freeze(files);
}

const SYSTEM_SCHEMAS = new Set([
  'ANONYMOUS', 'APEX_PUBLIC_USER', 'APPQOSSYS', 'AUDSYS', 'CTXSYS', 'DBSFWUSER', 'DBSNMP', 'DIP', 'DVSYS',
  'DVF', 'GGSYS', 'GSMADMIN_INTERNAL', 'GSMCATUSER', 'GSMUSER', 'LBACSYS', 'MDDATA', 'MDSYS', 'OJVMSYS',
  'OLAPSYS', 'ORACLE_OCM', 'ORDDATA', 'ORDPLUGINS', 'ORDSYS', 'OUTLN', 'REMOTE_SCHEDULER_AGENT', 'SYS', 'SYSTEM',
  'WMSYS', 'XDB', 'XS$NULL',
]);

function fetchType(metadata: Metadata<unknown>): ReturnType<NonNullable<ExecuteOptions['fetchTypeHandler']>> {
  const typeName = metadata.dbTypeName?.toUpperCase();
  if (typeName === 'NUMBER') return { type: optionalOracledb.STRING };
  if (typeName === 'CLOB' || typeName === 'NCLOB' || typeName === 'LONG') return { type: optionalOracledb.STRING };
  if (typeName === 'BLOB' || typeName === 'RAW' || typeName === 'LONG RAW') return { type: optionalOracledb.BUFFER };
  return undefined;
}

function nullableInteger(value: number | string | null): number | null {
  if (value === null) return null;
  const parsed = Number(value);
  return Number.isSafeInteger(parsed) ? parsed : null;
}

function matches(patterns: readonly RegExp[], value: string): boolean {
  return patterns.some((pattern) => pattern.test(value));
}

function tableIdentity(owner: string, table: string): string {
  return `${owner}.${table}`;
}

function buildOracleKeyRange(
  table: OracleCapturedTable,
  keyColumns: readonly string[],
  startKey: readonly unknown[] | null,
  maximumKey: readonly unknown[],
): { readonly sql: string; readonly binds: Record<string, unknown> } {
  if (keyColumns.length === 0) throw new SourceError('Oracle incremental snapshots require a primary or surrogate key');
  if (maximumKey.length !== keyColumns.length || startKey !== null && startKey.length !== keyColumns.length) {
    throw new SourceError('Oracle incremental snapshot key has the wrong number of values');
  }
  const binds: Record<string, unknown> = {};
  const expression = oracleIncrementalKeyExpression;
  const placeholder = (prefix: 'maximum' | 'start', index: number, value: unknown): string => {
    const name = `${prefix}_${index}`;
    const typeName = table.columns.find((column) => column.name === keyColumns[index])?.typeName;
    if (typeName !== undefined && isOracleTemporalType(typeName) && typeof value === 'string') {
      return temporalPlaceholder(oracleBaseTypeName(typeName), name, value, binds);
    }
    binds[name] = value;
    return `:${name}`;
  };
  const maximumValues = maximumKey.map((value, index) => placeholder('maximum', index, value));
  const maximum = keyColumns.map((name, index) => {
    const equalPrefix = keyColumns.slice(0, index).map((prefixName, prefixIndex) =>
      `${expression(prefixName)} = ${maximumValues[prefixIndex]}`);
    equalPrefix.push(`${expression(name)} < ${maximumValues[index]}`);
    return `(${equalPrefix.join(' AND ')})`;
  });
  maximum.push(`(${keyColumns.map((name, index) => `${expression(name)} = ${maximumValues[index]}`).join(' AND ')})`);
  const conditions = [`(${maximum.join(' OR ')})`];
  if (startKey !== null) {
    const startValues = startKey.map((value, index) => placeholder('start', index, value));
    const after = keyColumns.map((name, index) => {
      const equalPrefix = keyColumns.slice(0, index).map((prefixName, prefixIndex) =>
        `${expression(prefixName)} = ${startValues[prefixIndex]}`);
      equalPrefix.push(`${expression(name)} > ${startValues[index]}`);
      return `(${equalPrefix.join(' AND ')})`;
    });
    conditions.push(`(${after.join(' OR ')})`);
  }
  return Object.freeze({ sql: conditions.join(' AND '), binds });
}

function temporalPlaceholder(typeName: string, name: string, value: string, binds: Record<string, unknown>): string {
  const parsed = parseOracleDateTime(value);
  if (parsed === null) throw new SourceError(`Oracle incremental snapshot key value '${value}' is not a timestamp`);
  const canonical = formatOracleDateTime(parsed);
  const signed = canonical.startsWith('-') ? canonical : ` ${canonical}`;
  if (typeName === 'DATE') {
    binds[name] = signed.replace(/\.\d+.*$/, '');
    return `TO_DATE(:${name}, '${ORACLE_DATE_FORMAT}')`;
  }
  binds[name] = signed;
  return typeName === 'TIMESTAMP'
    ? `TO_TIMESTAMP(:${name}, '${ORACLE_TIMESTAMP_FORMAT}')`
    : `TO_TIMESTAMP_TZ(:${name}, '${ORACLE_TIMESTAMP_TZ_FORMAT}')`;
}

// Thin mode turns a date fetched as a string into JavaScript's Date text, so Oracle formats these columns itself.
function selectColumn(column: OracleCapturedColumn, qualifier = ''): string {
  const name = quoteIdentifier(column.name);
  switch (oracleBaseTypeName(column.typeName)) {
    case 'DATE': return `TO_CHAR(${qualifier}${name}, '${ORACLE_DATE_FORMAT}') AS ${name}`;
    case 'TIMESTAMP':
    case 'TIMESTAMP WITH LOCAL TIME ZONE':
      return `TO_CHAR(${qualifier}${name}, '${ORACLE_TIMESTAMP_FORMAT}') AS ${name}`;
    case 'TIMESTAMP WITH TIME ZONE': return `TO_CHAR(${qualifier}${name}, '${ORACLE_TIMESTAMP_TZ_FORMAT}') AS ${name}`;
    default: return qualifier.length === 0 ? name : `${qualifier}${name} AS ${name}`;
  }
}

function normalizeRows<T extends RawOracleRow>(table: OracleCapturedTable, rows: readonly T[]): readonly T[] {
  const temporal = table.columns.filter((column) => isOracleTemporalType(column.typeName));
  if (temporal.length === 0) return rows;
  return Object.freeze(rows.map((row) => {
    const normalized: RawOracleRow = { ...row };
    for (const column of temporal) {
      const value = row[column.name];
      if (typeof value !== 'string') continue;
      const parsed = parseOracleDateTime(value);
      if (parsed === null) {
        throw new SourceError(`Oracle returned an unreadable value '${value}' for ${table.schema}.${table.name}.${column.name}`);
      }
      normalized[column.name] = formatOracleDateTime(oracleBaseTypeName(column.typeName) === 'TIMESTAMP WITH LOCAL TIME ZONE'
        ? { ...parsed, offsetMinutes: 0 }
        : parsed);
    }
    return normalized as T;
  }));
}

function oracleIncrementalKeyExpression(name: string): string {
  return name.toUpperCase() === 'ROWID' ? 'source_row.ROWID' : `source_row.${quoteIdentifier(name)}`;
}

function qualifiedName(table: Pick<OracleCapturedTable, 'schema' | 'name'>): string {
  return `${quoteIdentifier(table.schema)}.${quoteIdentifier(table.name)}`;
}

function quoteIdentifier(identifier: string): string {
  return `"${identifier.replaceAll('"', '""')}"`;
}
