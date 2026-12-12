import oracle from 'oracledb';
import type { BindParameters, Connection, ConnectionAttributes, ExecuteOptions, Metadata } from 'oracledb';
import { SourceError } from '../core/errors.js';
import type { NormalizedOracleConnectorOptions, OracleSignalDataCollection } from './config.js';
import { Scn } from './scn.js';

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
}

export interface OracleTransactionStart {
  readonly transactionId: string;
  readonly startScn: Scn;
}

export interface OracleSnapshotState {
  readonly scn: Scn;
  readonly pendingTransactions: ReadonlyMap<string, Scn>;
}

interface RawOracleRow extends Record<string, unknown> {}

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
        privilege: oraclePrivilegeCode[this.options.connection.privilege],
      }),
      ...(this.options.connection.accessToken === undefined ? {} : {
        accessToken: this.options.connection.accessToken as unknown as ConnectionAttributes['accessToken'],
      }),
    };
    this.connection = await oracle.getConnection(attributes);
    await this.connection.execute("ALTER SESSION SET NLS_NUMERIC_CHARACTERS = '.,'", {}, { autoCommit: true });
    await this.connection.execute("ALTER SESSION SET NLS_DATE_FORMAT = 'YYYY-MM-DD\"T\"HH24:MI:SS'", {}, { autoCommit: true });
    await this.connection.execute("ALTER SESSION SET NLS_TIMESTAMP_FORMAT = 'YYYY-MM-DD\"T\"HH24:MI:SS.FF9'", {}, { autoCommit: true });
    await this.connection.execute("ALTER SESSION SET NLS_TIMESTAMP_TZ_FORMAT = 'YYYY-MM-DD\"T\"HH24:MI:SS.FF9 TZH:TZM'", {}, { autoCommit: true });
    await this.connection.execute("ALTER SESSION SET TIME_ZONE = 'UTC'", {}, { autoCommit: true });
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    const connection = this.connection;
    this.connection = null;
    if (connection !== null) await connection.close({ drop: true });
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
    const rows = this.options.transactionSnapshotBoundaryMode === 'skip'
      ? await this.query<{ readonly CURRENT_SCN: string }>(
        "SELECT TO_CHAR(CURRENT_SCN, 'TM9') AS CURRENT_SCN FROM V$DATABASE",
        {},
        signal,
      )
      : await this.query<{
        readonly CURRENT_SCN: string;
        readonly TRANSACTION_ID: string | null;
        readonly START_SCN: string | null;
      }>(
        "SELECT TO_CHAR(d.CURRENT_SCN, 'TM9') AS CURRENT_SCN, RAWTOHEX(t.XID) AS TRANSACTION_ID, " +
          "TO_CHAR(t.START_SCN, 'TM9') AS START_SCN FROM V$DATABASE d " +
          'LEFT OUTER JOIN V$TRANSACTION t ON t.START_SCN < d.CURRENT_SCN',
        {},
        signal,
      );
    const currentScn = rows[0]?.CURRENT_SCN;
    if (typeof currentScn !== 'string') throw new SourceError('Oracle did not return the snapshot system change number');
    const pendingTransactions = new Map<string, Scn>();
    for (const row of rows) {
      if (!('TRANSACTION_ID' in row) || !('START_SCN' in row)) continue;
      const transactionId = row.TRANSACTION_ID;
      const startScnValue = row.START_SCN;
      if (typeof transactionId !== 'string' || typeof startScnValue !== 'string') continue;
      const startScn = Scn.valueOf(startScnValue);
      if (startScn.compareTo(Scn.ONE) >= 0) pendingTransactions.set(transactionId, startScn);
    }
    return Object.freeze({ scn: Scn.valueOf(currentScn), pendingTransactions });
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
    return Object.freeze(rows.flatMap((row) => typeof row.START_SCN === 'string'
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
        "SELECT FIRST_CHANGE# FROM V$ARCHIVED_LOG WHERE NAME IS NOT NULL AND DELETED = 'NO' " +
          'AND RESETLOGS_ID = (SELECT RESETLOGS_ID FROM V$DATABASE) ' +
        'UNION ALL SELECT FIRST_CHANGE# FROM V$LOG)',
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
      "SELECT OWNER, TABLE_NAME FROM ALL_TABLES WHERE TEMPORARY = 'N' AND NESTED = 'NO' ORDER BY OWNER, TABLE_NAME",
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
        'FROM ALL_TAB_COLUMNS c ' +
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
    const columns = table.columns.map((column) => quoteIdentifier(column.name)).join(', ');
    const rowFilter = lastRowId === null ? '' : 'WHERE ROWID > CHARTOROWID(:last_row_id) ';
    const sql = `SELECT * FROM (SELECT ROWIDTOCHAR(ROWID) AS "__dbz_rowid", ${columns} ` +
      `FROM ${qualifiedName(table)} AS OF SCN TO_NUMBER(:snapshot_scn) ${rowFilter}ORDER BY ROWID) ` +
      'WHERE ROWNUM <= :fetch_size';
    const binds = {
      snapshot_scn: snapshotScn.toString(),
      fetch_size: fetchSize,
      ...(lastRowId === null ? {} : { last_row_id: lastRowId }),
    };
    return this.query(sql, binds, signal);
  }

  async readIncrementalSnapshotMaximumKey(
    table: OracleCapturedTable,
    keyColumns: readonly string[],
    additionalCondition: string,
    signal?: AbortSignal,
  ): Promise<readonly unknown[] | null> {
    const selection = keyColumns.map((name) =>
      `${oracleIncrementalKeyExpression(name)} AS ${quoteIdentifier(name)}`).join(', ');
    const order = keyColumns.map((name) => `${oracleIncrementalKeyExpression(name)} DESC`).join(', ');
    const where = additionalCondition.trim().length === 0 ? '' : ` WHERE (${additionalCondition})`;
    const rows = await this.query<RawOracleRow>(
      `SELECT ${selection} FROM ${qualifiedName(table)} source_row${where} ORDER BY ${order} FETCH FIRST 1 ROWS ONLY`,
      {},
      signal,
      1,
    );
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
        .map((column) => `source_row.${quoteIdentifier(column.name)} AS ${quoteIdentifier(column.name)}`),
    ].join(', ');
    const range = buildOracleKeyRange(keyColumns, startKey, maximumKey);
    const conditions = [additionalCondition.trim().length === 0 ? null : `(${additionalCondition})`, range.sql]
      .filter((condition): condition is string => condition !== null);
    const rows = await this.query<RawOracleRow>(
      `SELECT ${selection} FROM ${qualifiedName(table)} source_row WHERE ${conditions.join(' AND ')} ` +
        `ORDER BY ${keyColumns.map(oracleIncrementalKeyExpression).join(', ')} FETCH NEXT :fetch_size ROWS ONLY`,
      { ...range.binds, fetch_size: fetchSize },
      signal,
    );
    return Object.freeze(rows.map((row) => Object.freeze(row)));
  }

  async readIncrementalSnapshotRowCount(
    table: OracleCapturedTable,
    keyColumns: readonly string[],
    additionalCondition: string,
    maximumKey: readonly unknown[],
    signal?: AbortSignal,
  ): Promise<number | null> {
    const range = buildOracleKeyRange(keyColumns, null, maximumKey);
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
    const columns = table.columns.map((column) => quoteIdentifier(column.name)).join(', ');
    const rows = await this.query(
      `SELECT ${columns} FROM ${qualifiedName(table)} AS OF SCN TO_NUMBER(:snapshot_scn) ` +
        'WHERE ROWID = CHARTOROWID(:row_id)',
      { snapshot_scn: snapshotScn.toString(), row_id: rowId },
      signal,
      1,
    );
    return rows[0] ?? null;
  }

  async readLogMinerChanges(
    miningStartScn: Scn,
    afterCommitScn: Scn,
    toScn: Scn,
    signal?: AbortSignal,
  ): Promise<readonly OracleLogMinerChange[]> {
    if (toScn.compareTo(miningStartScn) <= 0 || toScn.compareTo(afterCommitScn) <= 0) return Object.freeze([]);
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
      const rows = await this.query<{
        readonly SCN: string;
        readonly START_SCN: string;
        readonly COMMIT_SCN: string | null;
        readonly XID: string | null;
        readonly ROW_ID: string | null;
        readonly OPERATION_CODE: number | string;
        readonly SEG_OWNER: string | null;
        readonly TABLE_NAME: string | null;
        readonly SSN: string | null;
        readonly RS_ID: string | null;
        readonly TIMESTAMP: Date | string | null;
        readonly START_TIMESTAMP?: Date | string | null;
        readonly COMMIT_TIMESTAMP?: Date | string | null;
        readonly SQL_REDO: string | null;
        readonly INFO: string | null;
        readonly USERNAME: string | null;
      }>(
        'SELECT TO_CHAR(SCN, \'TM9\') AS SCN, TO_CHAR(START_SCN, \'TM9\') AS START_SCN, ' +
          'TO_CHAR(COMMIT_SCN, \'TM9\') AS COMMIT_SCN, RAWTOHEX(XID) AS XID, ROW_ID, ' +
          'OPERATION_CODE, SEG_OWNER, TABLE_NAME, TO_CHAR(SSN, \'TM9\') AS SSN, RS_ID, TIMESTAMP, ' +
          `${this.options.logMiningBufferTrackStartTimestamp ? 'START_TIMESTAMP, ' : ''}` +
          `${this.options.logMiningBufferTrackCommitTimestamp ? 'COMMIT_TIMESTAMP, ' : ''}` +
          'SQL_REDO, INFO, USERNAME ' +
          'FROM V$LOGMNR_CONTENTS WHERE SCN > TO_NUMBER(:mining_start_scn) ' +
          'AND SCN <= TO_NUMBER(:end_scn) ' +
          'AND ((COMMIT_SCN > TO_NUMBER(:after_commit_scn) AND COMMIT_SCN <= TO_NUMBER(:end_scn)) OR ' +
          "(COMMIT_SCN IS NULL AND OPERATION_CODE = 5 AND INFO IN (' DDL', 'USER DDL (PlSql=0 RecDep=0)') " +
          'AND SCN > TO_NUMBER(:after_commit_scn))) AND OPERATION_CODE IN (1, 2, 3, 5) ' +
          'AND (OPERATION_CODE = 5 OR (ROW_ID IS NOT NULL AND SEG_OWNER IS NOT NULL AND TABLE_NAME IS NOT NULL)) ' +
          'ORDER BY NVL(COMMIT_SCN, SCN), SCN, RS_ID, SSN',
        {
          mining_start_scn: miningStartScn.toString(),
          after_commit_scn: afterCommitScn.toString(),
          end_scn: toScn.toString(),
        },
        signal,
      );
      return Object.freeze(rows.flatMap((row) => {
        const operation = Number(row.OPERATION_CODE);
        if (operation !== 1 && operation !== 2 && operation !== 3 && operation !== 5) return [];
        if (operation !== 5 && (row.ROW_ID === null || row.SEG_OWNER === null || row.TABLE_NAME === null)) return [];
        if (operation === 5 && (row.SEG_OWNER === null || row.TABLE_NAME === null || row.SQL_REDO === null)) return [];
        return [Object.freeze({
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
          redoSql: row.SQL_REDO,
          username: row.USERNAME,
        })];
      }));
    } finally {
      if (started) await this.execute('BEGIN SYS.DBMS_LOGMNR.END_LOGMNR; END;', {}, signal).catch(() => undefined);
    }
  }

  private async readLogFiles(fromScn: Scn, toScn: Scn, signal?: AbortSignal): Promise<readonly string[]> {
    const rows = await this.query<{ readonly NAME: string | null }>(
      "SELECT NAME FROM V$ARCHIVED_LOG WHERE NAME IS NOT NULL AND DELETED = 'NO' " +
        'AND RESETLOGS_ID = (SELECT RESETLOGS_ID FROM V$DATABASE) ' +
        'AND FIRST_CHANGE# <= TO_NUMBER(:end_scn) AND NEXT_CHANGE# > TO_NUMBER(:start_scn) ' +
        'UNION SELECT lf.MEMBER AS NAME FROM V$LOGFILE lf INNER JOIN V$LOG l ON l.GROUP# = lf.GROUP# ' +
        "WHERE lf.MEMBER IS NOT NULL AND l.STATUS IN ('CURRENT', 'ACTIVE') AND (lf.STATUS IS NULL OR lf.STATUS = 'VALID')",
      { start_scn: fromScn.toString(), end_scn: toScn.toString() },
      signal,
    );
    return Object.freeze([...new Set(rows.flatMap((row) => typeof row.NAME === 'string' ? [row.NAME] : []))]);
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
      outFormat: oracle.OUT_FORMAT_OBJECT,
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
    if (signal?.aborted) throw signal.reason ?? new Error('Oracle source task stopped');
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
      if (signal?.aborted) throw signal.reason ?? error;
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

const SYSTEM_SCHEMAS = new Set([
  'ANONYMOUS', 'APEX_PUBLIC_USER', 'APPQOSSYS', 'AUDSYS', 'CTXSYS', 'DBSFWUSER', 'DBSNMP', 'DIP', 'DVSYS',
  'DVF', 'GGSYS', 'GSMADMIN_INTERNAL', 'GSMCATUSER', 'GSMUSER', 'LBACSYS', 'MDDATA', 'MDSYS', 'OJVMSYS',
  'OLAPSYS', 'ORACLE_OCM', 'ORDDATA', 'ORDPLUGINS', 'ORDSYS', 'OUTLN', 'REMOTE_SCHEDULER_AGENT', 'SYS', 'SYSTEM',
  'WMSYS', 'XDB', 'XS$NULL',
]);

const oraclePrivilegeCode = {
  SYSDBA: oracle.SYSDBA,
  SYSOPER: oracle.SYSOPER,
  SYSASM: oracle.SYSASM,
  SYSBACKUP: oracle.SYSBACKUP,
  SYSDG: oracle.SYSDG,
  SYSKM: oracle.SYSKM,
  SYSRAC: oracle.SYSRAC,
} as const;

function fetchType(metadata: Metadata<unknown>): ReturnType<NonNullable<ExecuteOptions['fetchTypeHandler']>> {
  const typeName = metadata.dbTypeName?.toUpperCase();
  if (typeName === 'NUMBER') return { type: oracle.STRING };
  if (typeName === 'DATE' || typeName === 'TIMESTAMP' || typeName === 'TIMESTAMP WITH TIME ZONE' ||
    typeName === 'TIMESTAMP WITH LOCAL TIME ZONE') return { type: oracle.STRING };
  if (typeName === 'CLOB' || typeName === 'NCLOB' || typeName === 'LONG') return { type: oracle.STRING };
  if (typeName === 'BLOB' || typeName === 'RAW' || typeName === 'LONG RAW') return { type: oracle.BUFFER };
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
  const maximum = keyColumns.map((name, index) => {
    binds[`maximum_${index}`] = maximumKey[index];
    const equalPrefix = keyColumns.slice(0, index).map((prefixName, prefixIndex) =>
      `${expression(prefixName)} = :maximum_${prefixIndex}`);
    equalPrefix.push(`${expression(name)} < :maximum_${index}`);
    return `(${equalPrefix.join(' AND ')})`;
  });
  maximum.push(`(${keyColumns.map((name, index) => `${expression(name)} = :maximum_${index}`).join(' AND ')})`);
  const conditions = [`(${maximum.join(' OR ')})`];
  if (startKey !== null) {
    const after = keyColumns.map((name, index) => {
      binds[`start_${index}`] = startKey[index];
      const equalPrefix = keyColumns.slice(0, index).map((prefixName, prefixIndex) =>
        `${expression(prefixName)} = :start_${prefixIndex}`);
      equalPrefix.push(`${expression(name)} > :start_${index}`);
      return `(${equalPrefix.join(' AND ')})`;
    });
    conditions.push(`(${after.join(' OR ')})`);
  }
  return Object.freeze({ sql: conditions.join(' AND '), binds });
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
