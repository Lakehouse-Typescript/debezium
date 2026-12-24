import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { createServer } from 'node:net';
import test from 'node:test';
import { MemorySchemaHistoryStore } from '../dist/connect/index.js';
import { Schema } from '../dist/index.js';
import { OracleSourceConnector } from '../dist/oracle/index.js';
import { StoredOffsetStore } from '../scripts/fixtures/stored-offsets.mjs';

const oracledb = createRequire(import.meta.url)('oracledb');

// In-memory Oracle database that answers the statements of the connector at the node-oracledb boundary.
// Redo is rendered the way V$LOGMNR_CONTENTS documents it: one row per 4000 characters of SQL_REDO with CSF=1 on
// every row but the last, whole committed transactions in commit order, ROLLBACK=1 on undo records.
class FakeOracle {
  scn = 1_000n;
  tables = new Map();
  transactions = [];
  active = new Map();
  minedRanges = [];
  flushedScn = null;
  undoFrom = 0n;
  failures = [];
  connections = 0;
  logs = [{ thread: 1, sequence: 1, first: 1n, next: null, online: ['/redo/1a.log', '/redo/1b.log'], archived: [] }];

  table(name, columns, primaryKey = [columns[0].name], logging = 'all') {
    const table = {
      schema: 'APP',
      name,
      logging,
      primaryKey,
      columns: columns.map((column, index) => ({ precision: null, scale: null, nullable: index > 0, ...column })),
      history: [],
      created: this.scn,
    };
    this.tables.set(name, table);
    return table;
  }

  tick(count = 1n) {
    this.scn += count;
    return this.scn;
  }

  begin() {
    const id = `0A${String(this.transactions.length + this.active.size + 1).padStart(14, '0')}`;
    const transaction = new FakeTransaction(this, id, this.tick());
    this.active.set(id, transaction);
    return transaction;
  }

  rowAt(table, rowId, scn) {
    return table.history.filter((version) => version.rowId === rowId && version.scn <= scn).at(-1)?.row ?? null;
  }

  rowsAt(table, scn) {
    const ids = [...new Set(table.history.map((version) => version.rowId))].sort();
    return ids.flatMap((rowId) => {
      const row = this.rowAt(table, rowId, scn);
      return row === null ? [] : [{ rowId, row }];
    });
  }

  async connect() {
    this.connections++;
    const failure = this.connectFailures?.shift();
    if (failure !== undefined) throw failure;
    return new FakeConnection(this);
  }
}

function databaseError(code) {
  return Object.assign(new Error(`${code}: simulated`), { code });
}

class FakeTransaction {
  changes = [];
  rows = new Map();

  constructor(database, id, startScn) {
    Object.assign(this, { database, id, startScn });
  }

  insert(tableName, rowId, row, extra) {
    const table = this.database.tables.get(tableName);
    const complete = Object.fromEntries(table.columns.map((column) => [column.name, row[column.name] ?? null]));
    const listed = table.columns.filter((column) => !column.unlogged);
    this.record(1, table, rowId, null, complete, `insert into "APP"."${tableName}"(${listed.map(({ name }) => `"${name}"`).join(',')}) ` +
      `values (${listed.map((column) => literal(column, complete[column.name])).join(',')});`, extra);
  }

  update(tableName, rowId, changes, extra) {
    const table = this.database.tables.get(tableName);
    const before = this.current(table, rowId);
    const set = Object.entries(changes).map(([name, value]) =>
      `"${name}" = ${literal(table.columns.find((column) => column.name === name), value)}`).join(', ');
    this.record(3, table, rowId, before, { ...before, ...changes },
      `update "APP"."${tableName}" set ${set} where ${this.where(table, rowId, before)};`, extra);
  }

  delete(tableName, rowId, extra) {
    const table = this.database.tables.get(tableName);
    const before = this.current(table, rowId);
    this.record(2, table, rowId, before, null, `delete from "APP"."${tableName}" where ${this.where(table, rowId, before)};`, extra);
  }

  // Undo of the latest change, as written for a savepoint rollback or a failed statement.
  undo() {
    const change = this.changes.findLast((candidate) => !candidate.rollback && !candidate.undone);
    change.undone = true;
    const { table, rowId } = change;
    this.rows.set(`${table.name}:${rowId}`, change.before);
    const name = `"APP"."${table.name}"`;
    const [operation, sql] = change.operation === 1
      ? [2, `delete from ${name} where ROWID = '${rowId}';`]
      : change.operation === 2
        ? [1, `insert into ${name}(${table.columns.map((column) => `"${column.name}"`).join(',')}) values (${
          table.columns.map((column) => literal(column, change.before[column.name])).join(',')});`]
        : [3, `update ${name} set ${table.columns.map((column) =>
          `"${column.name}" = ${literal(column, change.before[column.name])}`).join(', ')} where ROWID = '${rowId}';`];
    this.changes.push({ scn: this.database.tick(), operation, table, rowId, sql, rollback: true });
  }

  ddl(sql, tableName) {
    this.changes.push({ scn: this.database.tick(), operation: 5, table: { schema: 'APP', name: tableName }, rowId: null, sql });
  }

  record(operation, table, rowId, before, after, sql, extra = {}) {
    this.rows.set(`${table.name}:${rowId}`, after);
    this.changes.push({ scn: this.database.tick(), operation, table, rowId, before, after, sql, ...extra });
  }

  current(table, rowId) {
    const key = `${table.name}:${rowId}`;
    return this.rows.has(key) ? this.rows.get(key) : this.database.rowAt(table, rowId, this.database.scn);
  }

  where(table, rowId, before) {
    const logged = table.columns.filter((column) => !column.unlogged &&
      (table.logging === 'all' || table.primaryKey.includes(column.name)));
    return [...logged.map((column) => before[column.name] === null
      ? `"${column.name}" IS NULL`
      : `"${column.name}" = ${literal(column, before[column.name])}`), `ROWID = '${rowId}'`].join(' and ');
  }

  commit(scn = this.database.tick()) {
    this.commitScn = scn;
    for (const [key, row] of this.rows) {
      const [name, rowId] = key.split(':');
      this.database.tables.get(name).history.push({ scn, rowId, row });
    }
    this.database.active.delete(this.id);
    this.database.transactions.push(this);
    return scn;
  }

  rollback() {
    this.database.active.delete(this.id);
  }
}

function literal(column, value) {
  if (column.redo !== undefined) return column.redo(value);
  if (value === null) return 'NULL';
  const text = `'${String(value).replaceAll("'", "''")}'`;
  if (column.type === 'DATE') return `TO_DATE(${text}, 'SYYYY-MM-DD"T"HH24:MI:SS')`;
  if (/^TIMESTAMP\(\d\)$/.test(column.type)) return `TO_TIMESTAMP(${text})`;
  if (/WITH TIME ZONE$/.test(column.type)) return `TO_TIMESTAMP_TZ(${text})`;
  if (column.type === 'RAW') return `HEXTORAW('${Buffer.from(value).toString('hex')}')`;
  return text;
}

class FakeConnection {
  logFiles = [];
  mining = null;
  closed = false;

  constructor(database) {
    this.database = database;
  }

  async break() {}

  async close() {
    this.closed = true;
  }

  async execute(sql, binds = {}, options = {}) {
    if (this.closed) throw databaseError('NJS-500');
    const failure = this.database.failures.findIndex(({ pattern }) => pattern.test(sql));
    if (failure >= 0) {
      const { code, disconnect } = this.database.failures.splice(failure, 1)[0];
      if (disconnect) this.closed = true;
      throw databaseError(code);
    }
    await this.database.onExecute?.(sql);
    const rows = this.rows(sql, binds, options);
    return rows === undefined ? {} : { rows };
  }

  rows(sql, binds, options) {
    const database = this.database;
    if (/^ALTER SESSION|DBMS_METADATA\.SET_TRANSFORM/.test(sql)) return undefined;
    if (sql.includes('ADD_LOGFILE')) return this.addLogFile(binds.file_name, sql);
    if (sql.includes('START_LOGMNR')) {
      this.mining = { start: BigInt(binds.mining_start_scn), end: BigInt(binds.end_scn), files: this.logFiles };
      return undefined;
    }
    if (sql.includes('END_LOGMNR')) {
      this.mining = null;
      return undefined;
    }
    if (sql.includes('V$LOGMNR_CONTENTS')) return this.logMinerRows(sql, binds);
    if (sql.includes('CON_NAME')) return [{ DATABASE_NAME: 'ORCL' }];
    if (sql.includes('GET_DDL')) return [{ TABLE_DDL: `CREATE TABLE "${binds.schemaName}"."${binds.tableName}" ()` }];
    if (sql.includes('LEFT OUTER JOIN V$TRANSACTION')) {
      const scn = String(database.tick());
      const active = [...database.active.values()];
      return active.length === 0
        ? [{ CURRENT_SCN: scn, TRANSACTION_ID: null, START_SCN: null }]
        : active.map(({ id, startScn }) => ({ CURRENT_SCN: scn, TRANSACTION_ID: id, START_SCN: String(startScn) }));
    }
    if (sql.includes('FROM V$TRANSACTION')) {
      return [...database.active.values()].map(({ id, startScn }) => ({ TRANSACTION_ID: id, START_SCN: String(startScn) }));
    }
    if (sql.includes('AS THREADS')) return [{ THREADS: String(database.redoThreads ?? 1) }];
    if (sql.includes('AS CURRENT_SCN')) return [{ CURRENT_SCN: String(database.tick()) }];
    if (sql.includes('AS FIRST_SCN')) {
      const available = database.logs.filter((log) => log.online.length > 0 || log.archived.some((file) => file.name !== null));
      return [{ FIRST_SCN: String(available.map(({ first }) => first).reduce((left, right) => left < right ? left : right)) }];
    }
    if (sql.includes('V$ARCHIVED_LOG')) return this.logFileRows(sql, binds);
    if (sql.includes('FROM ALL_TABLES')) {
      return [...database.tables.values()].map(({ schema, name }) => ({ OWNER: schema, TABLE_NAME: name }));
    }
    if (sql.includes('FROM ALL_TAB_COL')) {
      // ALL_TAB_COLUMNS filters hidden columns itself; HIDDEN_COLUMN and VIRTUAL_COLUMN exist in ALL_TAB_COLS only.
      if (/ALL_TAB_COLUMNS/.test(sql) && /HIDDEN_COLUMN|VIRTUAL_COLUMN/.test(sql)) throw databaseError('ORA-00904');
      return [...database.tables.values()].flatMap((table) => table.columns.map((column, index) => ({
        OWNER: table.schema,
        TABLE_NAME: table.name,
        COLUMN_NAME: column.name,
        DATA_TYPE: column.type,
        DATA_PRECISION: column.precision,
        DATA_SCALE: column.scale,
        DATA_LENGTH: column.length ?? 22,
        CHAR_LENGTH: column.length ?? 0,
        NULLABLE: column.nullable ? 'Y' : 'N',
        COLUMN_ID: index + 1,
        HIDDEN_COLUMN: 'NO',
        IDENTITY_COLUMN: 'NO',
        VIRTUAL_COLUMN: column.virtual ? 'YES' : 'NO',
        DATA_DEFAULT: null,
        COLUMN_COMMENT: null,
        TABLE_COMMENT: null,
      })));
    }
    if (sql.includes('FROM ALL_CONSTRAINTS')) {
      return [...database.tables.values()].flatMap((table) => table.primaryKey.map((name, index) => ({
        OWNER: table.schema, TABLE_NAME: table.name, COLUMN_NAME: name, POSITION: index + 1,
      })));
    }
    const signal = /^(INSERT INTO|DELETE FROM) "APP"."(\w+)"/.exec(sql);
    if (signal !== null) return this.writeSignal(signal[1], signal[2], binds);
    const target = /FROM "APP"\."(\w+)" (AS OF SCN|source_row)/.exec(sql);
    if (target === null) throw new Error(`Unexpected statement: ${sql}`);
    const table = database.tables.get(target[1]);
    if (table === undefined) throw databaseError('ORA-00942');
    return target[2] === 'source_row'
      ? this.incrementalRows(sql, binds, options, table)
      : this.flashbackRows(sql, binds, options, table);
  }

  writeSignal(kind, name, binds) {
    const transaction = this.database.begin();
    const rowId = `SIG${binds.signal_id}`;
    if (kind === 'INSERT INTO') {
      transaction.insert(name, rowId, { id: binds.signal_id, type: binds.signal_type, data: binds.signal_data });
    } else transaction.delete(name, rowId);
    transaction.commit();
    return undefined;
  }

  flashbackRows(sql, binds, options, table) {
    const database = this.database;
    const scn = BigInt(binds.snapshot_scn);
    if (scn < database.undoFrom) throw databaseError('ORA-01555');
    const columns = table.columns.filter(({ name }) => sql.includes(`"${name}"`));
    if (binds.row_id !== undefined) {
      const row = database.rowAt(table, binds.row_id, scn);
      return row === null ? [] : [this.fetched(sql, columns, row, options)];
    }
    return database.rowsAt(table, scn)
      .filter(({ rowId }) => binds.last_row_id === undefined || rowId > binds.last_row_id)
      .slice(0, Number(binds.fetch_size))
      .map(({ rowId, row }) => ({ __dbz_rowid: rowId, ...this.fetched(sql, columns, row, options) }));
  }

  incrementalRows(sql, binds, options, table) {
    const key = table.primaryKey[0];
    const rows = this.database.rowsAt(table, this.database.scn).map(({ row }) => row)
      .sort((left, right) => left[key] < right[key] ? -1 : 1);
    const inRange = rows.filter((row) => (binds.maximum_0 === undefined || row[key] <= binds.maximum_0) &&
      (binds.start_0 === undefined || row[key] > binds.start_0));
    if (sql.includes('COUNT(*)')) return [{ TOTAL: String(inRange.length) }];
    const columns = table.columns.filter(({ name }) => sql.slice(0, sql.indexOf(' FROM ')).includes(`"${name}"`));
    return (sql.includes('DESC FETCH FIRST 1') ? rows.slice(-1) : inRange.slice(0, binds.fetch_size))
      .map((row) => this.fetched(sql, columns, row, options));
  }

  // Thin mode builds a JavaScript Date for DATE and TIMESTAMP and calls toString() on it when a string is requested.
  fetched(sql, columns, row, options) {
    return Object.fromEntries(columns.map((column) => {
      const value = row[column.name];
      const dbTypeName = column.type.replace(/\(\d+\)/g, '');
      if (value === null || !/^(?:DATE|TIMESTAMP)/.test(dbTypeName)) return [column.name, value];
      if (new RegExp(`TO_CHAR\\((?:source_row\\.)?"${column.name}"`).test(sql)) return [column.name, value];
      const date = new Date(/[Z+]|-\d\d:\d\d$/.test(value) ? value : `${value}Z`);
      return [column.name, options.fetchTypeHandler?.({ name: column.name, dbTypeName })?.type === oracledb.STRING
        ? date.toString()
        : date];
    }));
  }

  addLogFile(name, sql) {
    const log = this.database.logs.find((candidate) => candidate.online.includes(name) ||
      candidate.archived.some((file) => file.name === name));
    if (log === undefined) throw databaseError('ORA-01284');
    if (sql.includes('DBMS_LOGMNR.NEW')) this.logFiles = [];
    if (this.logFiles.includes(log)) throw databaseError('ORA-01289');
    this.logFiles.push(log);
    return undefined;
  }

  logFileRows(sql, binds) {
    const start = BigInt(binds.start_scn);
    const end = BigInt(binds.end_scn);
    const overlaps = (log) => log.first <= end && (log.next === null || log.next > start);
    if (!sql.includes('SEQUENCE#')) {
      return this.database.logs.flatMap((log) => [
        ...(overlaps(log) ? log.archived.filter((file) => file.name !== null) : []),
        ...log.online.filter(() => ['CURRENT', 'ACTIVE'].includes(log.status ?? 'CURRENT')).map((name) => ({ name })),
      ]).map(({ name }) => ({ NAME: name }));
    }
    const identity = (log) => ({ THREAD_ID: String(log.thread), SEQUENCE_ID: String(log.sequence) });
    return this.database.logs.filter(overlaps).flatMap((log) => [
      ...log.archived.map(({ name }) => ({ TYPE: 'ARCHIVED', NAME: name, ...identity(log) })),
      ...(log.online.length === 0 ? [] : [{ TYPE: 'ONLINE', NAME: log.online[0], ...identity(log) }]),
    ]);
  }

  logMinerRows(sql, binds) {
    const { start, end, files } = this.mining;
    this.database.minedRanges.push({ start, end });
    const flushed = this.database.flushedScn ?? end;
    const visible = (scn) => scn >= start && scn <= end && scn <= flushed &&
      files.some((log) => log.first <= scn && (log.next === null || scn < log.next));
    const rows = this.database.transactions
      .filter(({ commitScn }) => commitScn <= end && commitScn <= flushed)
      .sort((left, right) => left.commitScn < right.commitScn ? -1 : left.commitScn > right.commitScn ? 1 : 0)
      .flatMap((transaction) => transaction.changes.filter(({ scn }) => visible(scn)).flatMap((change, index) => {
        const pieces = change.sql.match(/[\s\S]{1,4000}/g);
        return pieces.map((piece, pieceIndex) => ({
          SCN: String(change.scn),
          START_SCN: String(transaction.startScn),
          COMMIT_SCN: String(transaction.commitScn),
          XID: transaction.id,
          ROW_ID: change.rowId,
          OPERATION_CODE: String(change.operation),
          SEG_OWNER: change.table.schema,
          TABLE_NAME: change.table.name,
          SSN: String(change.ssn ?? 0),
          RS_ID: ` 0x${String(index).padStart(6, '0')}`,
          TIMESTAMP: '2026-12-23T08:00:00+00:00',
          START_TIMESTAMP: '2026-12-23T08:00:00+00:00',
          COMMIT_TIMESTAMP: '2026-12-23T08:00:00+00:00',
          SQL_REDO: piece,
          CSF: pieceIndex === pieces.length - 1 ? '0' : '1',
          ROLLBACK: change.rollback ? '1' : '0',
          INFO: change.operation === 5 ? 'USER DDL (PlSql=1 RecDep=0)' : null,
          USERNAME: 'APP',
        }));
      }));
    const from = binds.from_commit_scn === undefined ? BigInt(binds.after_commit_scn) + 1n : BigInt(binds.from_commit_scn);
    return rows.filter((row) => BigInt(row.SCN) > BigInt(binds.mining_start_scn) && BigInt(row.COMMIT_SCN) >= from &&
      (sql.includes('INTERNAL DDL') || row.INFO === null || row.INFO === 'USER DDL (PlSql=0 RecDep=0)'));
  }
}

const ID = { name: 'ID', type: 'NUMBER', precision: 9, scale: 0 };
const NAME = { name: 'NAME', type: 'VARCHAR2', length: 4000 };

async function until(condition, message = 'condition was not met in time') {
  const deadline = Date.now() + 20_000;
  while (!condition()) {
    if (Date.now() > deadline) assert.fail(message);
    await new Promise((resolve) => setTimeout(resolve, 2));
  }
}

// Runs the connector as the source worker does: write, commitRecord, persist the last offset, commit.
class Capture {
  records = [];
  failure = null;

  constructor(database, options = {}, store = new StoredOffsetStore(), history = new MemorySchemaHistoryStore()) {
    this.database = database;
    this.store = store;
    this.history = history;
    this.options = {
      connection: { user: 'c##dbz', password: 'test', connectString: 'fake/ORCL' },
      topicPrefix: 'server',
      logMiningPollIntervalMs: 1,
      includeSchemaChanges: false,
      ...options,
      schemaHistoryStore: { load: () => history.load(), append: (record) => history.append(record) },
    };
  }

  async start(afterBatch = () => undefined) {
    oracledb.getConnection = () => this.database.connect();
    this.connector = new OracleSourceConnector(this.options);
    this.controller = new AbortController();
    const context = {
      config: {},
      offsets: this.store,
      sourceOffsets: this.store,
      signal: this.controller.signal,
      requestTaskReconfiguration() {},
      raiseError: (error) => { this.failure ??= error; },
    };
    await this.connector.start({}, context);
    this.task = this.connector.taskFactory().create();
    await this.task.start({}, context);
    this.loop = this.poll(afterBatch).catch((error) => {
      if (!this.controller.signal.aborted) this.failure ??= error;
    });
    return this;
  }

  async poll(afterBatch) {
    while (!this.controller.signal.aborted) {
      const batch = await this.task.poll();
      if (batch === null) {
        if (this.task.isFinished()) return;
        continue;
      }
      if (this.controller.signal.aborted) return;
      this.records.push(...batch);
      for (const record of batch) this.task.commitRecord(record);
      await this.store.commitBatch(batch.map((record) => ({ partition: record.sourcePartition, offset: record.sourceOffset })));
      if (afterBatch(batch) === 'crash') {
        this.controller.abort(new Error('crash'));
        return;
      }
      await this.task.commit();
    }
  }

  async waitFor(count) {
    await until(() => this.failure !== null || this.records.length >= count,
      `expected ${count} records, got ${this.records.length}`);
    if (this.failure !== null) throw this.failure;
    return this.records;
  }

  // Waits until the connector has mined everything that is committed now.
  async settle() {
    const target = this.database.scn;
    const seen = this.database.minedRanges.length;
    await until(() => this.failure !== null ||
      this.database.minedRanges.slice(seen).filter(({ end }) => end >= target).length >= 2, 'the connector stopped mining');
    if (this.failure !== null) throw this.failure;
    return this.records;
  }

  async stop() {
    this.controller?.abort(new Error('stop'));
    await this.task?.stop();
    await this.loop;
  }
}

async function capture(t, database, options, store, history) {
  const running = new Capture(database, options, store, history);
  t.after(() => running.stop());
  return running.start();
}

function plain(value) {
  if (Buffer.isBuffer(value) || value instanceof Uint8Array) return `0x${Buffer.from(value).toString('hex')}`;
  if (value !== null && typeof value === 'object' && value.schema?.fields !== undefined) {
    return Object.fromEntries(value.schema.fields.map(({ name }) => [name, plain(value.get(name))]));
  }
  return value;
}

function change(record) {
  if (record.value === null) return `tombstone ${plain(record.key).ID}`;
  const { op, before, after } = plain(record.value);
  return { op, before, after };
}

function decimal(value, scale) {
  const bytes = Buffer.from(value.slice(2), 'hex');
  const unscaled = BigInt.asIntN(bytes.length * 8, BigInt(value));
  const digits = (unscaled < 0n ? -unscaled : unscaled).toString().padStart(scale + 1, '0');
  return `${unscaled < 0n ? '-' : ''}${digits.slice(0, digits.length - scale)}${scale === 0 ? '' : `.${digits.slice(-scale)}`}`;
}

test('Oracle snapshots and streams DATE and TIMESTAMP columns with their exact values', async (t) => {
  const database = new FakeOracle();
  database.table('T', [
    ID,
    { name: 'D', type: 'DATE' },
    { name: 'TS3', type: 'TIMESTAMP(3)', scale: 3 },
    { name: 'TS6', type: 'TIMESTAMP(6)', scale: 6 },
    { name: 'TS9', type: 'TIMESTAMP(9)', scale: 9 },
    { name: 'TZ', type: 'TIMESTAMP(6) WITH TIME ZONE', scale: 6 },
  ]);
  const row = {
    ID: '1',
    D: '2026-12-23T01:02:03',
    TS3: '1969-12-31T23:59:59.999000000',
    TS6: '2026-12-23T01:02:03.123456000',
    TS9: '2026-12-23T01:02:03.123456789',
    TZ: '2026-12-23T01:02:03.120000000+05:30',
  };
  const ancient = { ID: '2', D: '-0044-03-15T00:00:00', TS9: '9999-12-31T23:59:59.000000000' };
  const setup = database.begin();
  setup.insert('T', 'AAA1', row);
  setup.insert('T', 'AAA2', ancient);
  setup.commit();
  const running = await capture(t, database);
  await running.waitFor(2);
  const live = database.begin();
  live.insert('T', 'AAA3', { ...row, ID: '3' });
  live.insert('T', 'AAA4', { ...ancient, ID: '4' });
  live.commit();
  const records = await running.waitFor(4);
  const seconds = BigInt(Date.UTC(2026, 11, 23, 1, 2, 3)) / 1000n;
  for (const record of [records[0], records[2]]) {
    const { after } = change(record);
    assert.equal(after.D, seconds * 1000n);
    assert.equal(after.TS3, -1n);
    assert.equal(after.TS6, seconds * 1_000_000n + 123_456n);
    assert.equal(after.TS9, seconds * 1_000_000_000n + 123_456_789n);
    assert.equal(after.TZ, '2026-12-23T01:02:03.12+05:30');
  }
  for (const record of [records[1], records[3]]) {
    const { after } = change(record);
    // 44 BC is the astronomical year -43.
    assert.equal(after.D, BigInt(new Date('-000043-03-15T00:00:00Z').getTime()));
    assert.equal(after.TS9, 2n ** 63n - 1n);
  }
  const fields = records[0].valueSchema.field('after').schema;
  assert.deepEqual(['D', 'TS3', 'TS6', 'TS9', 'TZ'].map((name) => fields.field(name).schema.name), [
    'io.debezium.time.Timestamp', 'io.debezium.time.Timestamp', 'io.debezium.time.MicroTimestamp',
    'io.debezium.time.NanoTimestamp', 'io.debezium.time.ZonedTimestamp',
  ]);
});

test('Oracle numbers keep their sign, leading decimal point, exponent, and full precision', async (t) => {
  const columns = [
    ID,
    { name: 'AMOUNT', type: 'NUMBER', precision: 10, scale: 2 },
    { name: 'WHOLE', type: 'NUMBER', precision: null, scale: 0 },
    { name: 'BIG', type: 'NUMBER', precision: 18, scale: 0 },
    { name: 'ROUNDED', type: 'NUMBER', precision: 30, scale: -2 },
    { name: 'ANYTHING', type: 'NUMBER' },
    { name: 'RATIO', type: 'BINARY_DOUBLE' },
  ];
  const row = {
    ID: '-7', AMOUNT: '-.05', WHOLE: '-170141183460469231731', BIG: '-999999999999999999', ROUNDED: '-12300', ANYTHING: '-.5',
    RATIO: '-Inf',
  };
  for (const decimalHandlingMode of ['precise', 'string']) {
    const database = new FakeOracle();
    database.table('T', columns);
    const setup = database.begin();
    setup.insert('T', 'AAA1', row);
    setup.commit();
    const running = await capture(t, database, { decimalHandlingMode });
    await running.waitFor(1);
    const live = database.begin();
    live.insert('T', 'AAA2', { ...row, BIG: '-1E+17' });
    live.commit();
    const [snapshot, streamed] = (await running.waitFor(2)).map((record) => change(record).after);
    for (const after of [snapshot, streamed]) {
      assert.equal(after.RATIO, Number.NEGATIVE_INFINITY);
      if (decimalHandlingMode === 'string') {
        assert.deepEqual([after.ID, after.AMOUNT, after.WHOLE, after.ANYTHING], ['-7', '-0.05', row.WHOLE, '-0.5']);
        continue;
      }
      assert.equal(after.ID, -7);
      assert.equal(decimal(after.AMOUNT, 2), '-0.05');
      assert.equal(decimal(after.WHOLE, 0), row.WHOLE);
      assert.equal(decimal(after.ROUNDED, 0), '-123');
      assert.equal(after.ANYTHING.scale, 1);
      assert.equal(decimal(after.ANYTHING.value, 1), '-0.5');
    }
    assert.equal(String(snapshot.BIG), '-999999999999999999');
    assert.equal(String(streamed.BIG), '-100000000000000000');
    await running.stop();
  }
});

test('Oracle emits every change of a row that one transaction changes several times', async (t) => {
  const database = new FakeOracle();
  database.table('T', [ID, NAME]);
  const running = await capture(t, database);
  await until(() => database.minedRanges.length > 0);
  const transaction = database.begin();
  transaction.insert('T', 'AAA1', { ID: '1', NAME: 'a' });
  transaction.update('T', 'AAA1', { NAME: 'b' });
  transaction.update('T', 'AAA1', { NAME: null });
  transaction.delete('T', 'AAA1');
  transaction.commit();
  await running.waitFor(5);
  assert.deepEqual((await running.settle()).map(change), [
    { op: 'c', before: null, after: { ID: 1, NAME: 'a' } },
    { op: 'u', before: { ID: 1, NAME: 'a' }, after: { ID: 1, NAME: 'b' } },
    { op: 'u', before: { ID: 1, NAME: 'b' }, after: { ID: 1, NAME: null } },
    { op: 'd', before: { ID: 1, NAME: null }, after: null },
    'tombstone 1',
  ]);
});

test('Oracle streams changes whose undo has expired', async (t) => {
  const database = new FakeOracle();
  database.table('T', [ID, NAME]);
  const running = await capture(t, database);
  await until(() => database.minedRanges.length > 0);
  database.undoFrom = 1n << 62n;
  const transaction = database.begin();
  transaction.insert('T', 'AAA1', { ID: '1', NAME: 'x' });
  transaction.commit();
  assert.deepEqual((await running.waitFor(1)).map(change), [{ op: 'c', before: null, after: { ID: 1, NAME: 'x' } }]);
});

test('Oracle joins SQL_REDO that continues over several LogMiner rows', async (t) => {
  const database = new FakeOracle();
  database.table('T', [ID, NAME, { name: 'NOTE', type: 'VARCHAR2', length: 4000 }]);
  const running = await capture(t, database);
  await until(() => database.minedRanges.length > 0);
  const name = `it's; "quoted", and where ${"'".repeat(1500)} NULL `.repeat(2);
  const note = `line one\n) values ('${'é'.repeat(3900)}`;
  const transaction = database.begin();
  transaction.insert('T', 'AAA1', { ID: '1', NAME: name, NOTE: note });
  transaction.update('T', 'AAA1', { NOTE: `${note}!` });
  transaction.commit();
  await running.waitFor(2);
  assert.deepEqual((await running.settle()).map(change), [
    { op: 'c', before: null, after: { ID: 1, NAME: name, NOTE: note } },
    { op: 'u', before: { ID: 1, NAME: name, NOTE: note }, after: { ID: 1, NAME: name, NOTE: `${note}!` } },
  ]);
});

test('Oracle leaves out changes that a savepoint rollback undid', async (t) => {
  const database = new FakeOracle();
  database.table('T', [ID, NAME]);
  const running = await capture(t, database);
  await until(() => database.minedRanges.length > 0);
  const transaction = database.begin();
  transaction.insert('T', 'AAA1', { ID: '1', NAME: 'kept' });
  transaction.insert('T', 'AAA2', { ID: '2', NAME: 'undone' });
  transaction.undo();
  transaction.update('T', 'AAA1', { NAME: 'undone' });
  transaction.undo();
  transaction.delete('T', 'AAA1');
  transaction.undo();
  transaction.update('T', 'AAA1', { NAME: 'final' });
  transaction.commit();
  await running.waitFor(2);
  assert.deepEqual((await running.settle()).map(change), [
    { op: 'c', before: null, after: { ID: 1, NAME: 'kept' } },
    { op: 'u', before: { ID: 1, NAME: 'kept' }, after: { ID: 1, NAME: 'final' } },
  ]);
});

test('Oracle resumes inside a transaction and among transactions that share a commit SCN', async (t) => {
  const database = new FakeOracle();
  database.table('T', [ID, NAME]);
  const store = new StoredOffsetStore();
  const first = new Capture(database, { incrementalSnapshotChunkSize: 3 }, store);
  let batches = 0;
  await first.start(() => ++batches === 2 ? 'crash' : undefined);
  await until(() => database.minedRanges.length > 0);
  const transactions = [database.begin(), database.begin(), database.begin()];
  for (const [index, transaction] of transactions.entries()) {
    for (let row = 1; row <= 4; row++) transaction.insert('T', `AAA${index}${row}`, { ID: String(index * 10 + row), NAME: 'x' });
  }
  const commitScn = database.tick();
  for (const transaction of transactions) transaction.commit(commitScn);
  await until(() => first.controller.signal.aborted);
  await first.stop();

  const second = await capture(t, database, { incrementalSnapshotChunkSize: 3 }, store);
  await until(() => first.records.length + second.records.length >= 12 || second.failure !== null);
  await second.settle();
  const ids = [...first.records, ...second.records].map((record) => plain(record.value).after.ID);
  assert.deepEqual(ids, [1, 2, 3, 4, 11, 12, 13, 14, 21, 22, 23, 24]);
});

test('Oracle delivers a transaction that stays open over many mining passes and a restart', async (t) => {
  const database = new FakeOracle();
  database.table('T', [ID, NAME]);
  const store = new StoredOffsetStore();
  const first = new Capture(database, {}, store);
  await first.start();
  await until(() => database.minedRanges.length > 0);
  const long = database.begin();
  long.insert('T', 'AAL1', { ID: '100', NAME: 'long' });
  for (let id = 1; id <= 5; id++) {
    const short = database.begin();
    short.insert('T', `AAS${id}`, { ID: String(id), NAME: 'short' });
    short.commit();
    await first.waitFor(id);
    await first.settle();
  }
  await first.stop();
  long.insert('T', 'AAL2', { ID: '101', NAME: 'long' });
  long.commit();

  const second = await capture(t, database, {}, store);
  await second.waitFor(2);
  await second.settle();
  assert.deepEqual(first.records.map((record) => plain(record.value).after.ID), [1, 2, 3, 4, 5]);
  assert.deepEqual(second.records.map((record) => plain(record.value).after.ID), [100, 101]);
});

test('Oracle delivers a transaction that commits just before the active transactions are listed', async (t) => {
  const database = new FakeOracle();
  database.table('T', [ID, NAME]);
  const running = await capture(t, database);
  await running.settle();
  const late = database.begin();
  late.insert('T', 'AAL1', { ID: '1', NAME: 'late' });
  await running.settle();
  // The commit is done, so V$TRANSACTION no longer lists it, but its redo has not reached the log file yet.
  database.flushedScn = database.scn;
  late.commit();
  await running.settle();
  await running.settle();
  assert.equal(running.records.length, 0);
  database.flushedScn = null;
  const other = database.begin();
  other.insert('T', 'AAL2', { ID: '2', NAME: 'other' });
  other.commit();
  await running.waitFor(2);
  assert.deepEqual((await running.settle()).map((record) => plain(record.value).after.ID), [1, 2]);
});

test('Oracle moves the mining window and the saved offset forward while captured tables are quiet', async (t) => {
  const database = new FakeOracle();
  database.table('T', [ID, NAME]);
  database.table('OTHER', [ID, NAME]);
  const store = new StoredOffsetStore();
  const options = { tableIncludeList: ['APP\\.T'] };
  const running = new Capture(database, options, store);
  await running.start();
  for (let id = 1; id <= 6; id++) {
    const other = database.begin();
    other.insert('OTHER', `AAO${id}`, { ID: String(id), NAME: 'x' });
    other.commit();
    await running.settle();
  }
  const oldest = database.transactions[2].startScn;
  assert.ok(database.minedRanges.at(-1).start >= oldest, 'the mining window still starts at the first transaction');
  assert.equal(running.records.length, 0);
  await running.stop();
  const offset = await store.getOffset({ server: 'server' });
  assert.ok(offset !== null, 'a quiet connector has to save where it started');
  const live = database.begin();
  live.insert('T', 'AAA1', { ID: '1', NAME: 'x' });
  live.commit();
  const second = await capture(t, database, { ...options, snapshotMode: 'no_data' }, store);
  assert.equal(plain((await second.waitFor(1))[0].value).op, 'c');
});

test('Oracle mines one copy of each redo log and reports a missing one', async (t) => {
  const database = new FakeOracle();
  database.table('T', [ID, NAME]);
  const [log] = database.logs;
  const running = await capture(t, database);
  await until(() => database.minedRanges.length > 0);
  const switchLog = () => {
    const current = database.logs.at(-1);
    current.next = database.tick();
    current.status = 'ACTIVE';
    current.archived = [{ name: `/arch1/${current.sequence}.arc` }, { name: `/arch2/${current.sequence}.arc` }];
    const sequence = current.sequence + 1;
    database.logs.push({
      thread: 1, sequence, first: current.next, next: null, archived: [], online: [`/redo/${sequence}a.log`, `/redo/${sequence}b.log`],
    });
  };
  const open = database.begin();
  open.insert('T', 'AAA1', { ID: '1', NAME: 'x' });
  switchLog();
  open.insert('T', 'AAA2', { ID: '2', NAME: 'x' });
  switchLog();
  open.commit();
  assert.deepEqual((await running.waitFor(2)).map((record) => plain(record.value).after.ID), [1, 2]);

  const lost = database.begin();
  lost.insert('T', 'AAA3', { ID: '3', NAME: 'x' });
  const [, , current] = database.logs;
  switchLog();
  lost.insert('T', 'AAA4', { ID: '4', NAME: 'x' });
  switchLog();
  current.online = [];
  current.archived = [{ name: null }];
  log.online = ['/redo/1a.log'];
  lost.commit();
  await until(() => running.failure !== null || running.records.length > 2);
  assert.match(String(running.failure), /redo log sequence 3 of thread 1 is no longer available/);
});

test('Oracle reconnects after the database connection breaks and repeats nothing', async (t) => {
  const database = new FakeOracle();
  database.table('T', [ID, NAME]);
  const running = await capture(t, database);
  const insert = (id) => {
    const transaction = database.begin();
    transaction.insert('T', `AAA${id}`, { ID: String(id), NAME: 'x' });
    transaction.commit();
  };
  insert(1);
  await running.waitFor(1);
  database.failures.push({ pattern: /START_LOGMNR/, code: 'ORA-03113', disconnect: true });
  database.connectFailures = [databaseError('ORA-12541')];
  insert(2);
  await running.waitFor(2);
  assert.deepEqual((await running.settle()).map((record) => plain(record.value).after.ID), [1, 2]);
  assert.equal(database.connections, 3);
});

test('Oracle keeps reconnecting while the listener does not know the restarted database yet', async (t) => {
  // node-oracledb in thin mode reports ORA-12514 and ORA-12505 of the listener, and failed name lookups, with its own codes.
  for (const code of ['NJS-518', 'NJS-519', 'NJS-530']) {
    const database = new FakeOracle();
    database.table('T', [ID, NAME]);
    const running = await capture(t, database);
    await running.settle();
    database.connectFailures = [databaseError(code)];
    database.failures.push({ pattern: /START_LOGMNR/, code: 'NJS-500', disconnect: true });
    const transaction = database.begin();
    transaction.insert('T', 'AAA1', { ID: '1', NAME: 'x' });
    transaction.commit();
    assert.equal((await running.waitFor(1)).length, 1, code);
    await running.stop();
  }
});

test('Oracle turns a primary key update into a delete, a tombstone, and a create', async (t) => {
  const database = new FakeOracle();
  database.table('T', [ID, NAME]);
  const running = await capture(t, database, { provideTransactionMetadata: true });
  await until(() => database.minedRanges.length > 0);
  const transaction = database.begin();
  transaction.insert('T', 'AAA1', { ID: '1', NAME: 'x' });
  transaction.update('T', 'AAA1', { ID: '2' });
  transaction.commit();
  const records = (await running.waitFor(6)).slice(1, 5);
  assert.deepEqual(records.map(change), [
    { op: 'c', before: null, after: { ID: 1, NAME: 'x' } },
    { op: 'd', before: { ID: 1, NAME: 'x' }, after: null },
    'tombstone 1',
    { op: 'c', before: null, after: { ID: 2, NAME: 'x' } },
  ]);
  assert.deepEqual(records.map((record) => plain(record.key).ID), [1, 1, 1, 2]);
  assert.deepEqual(records.map((record) => record.headers.map(({ key, value }) => [key, plain(value).ID])), [
    [], [['__debezium.newkey', 2]], [['__debezium.newkey', 2]], [['__debezium.oldkey', 1]],
  ]);
  assert.equal(plain(running.records[5].value).event_count, 3);
});

test('Oracle fills columns that redo lacks and marks LOB values it can no longer read', async (t) => {
  const database = new FakeOracle();
  const lob = { name: 'DOC', type: 'CLOB', redo: () => 'EMPTY_CLOB()' };
  database.table('T', [ID, NAME, { name: 'CODE', type: 'VARCHAR2', length: 10 }, lob], ['ID'], 'primary key');
  const setup = database.begin();
  setup.insert('T', 'AAA1', { ID: '1', NAME: 'a', CODE: 'c1', DOC: 'first text' });
  setup.commit();
  const running = await capture(t, database);
  await running.waitFor(1);
  await until(() => database.minedRanges.length > 0);
  const transaction = database.begin();
  transaction.update('T', 'AAA1', { CODE: 'c2' });
  transaction.update('T', 'AAA1', { NAME: 'b' });
  transaction.commit();
  assert.deepEqual((await running.waitFor(3)).slice(1).map(change), [
    {
      op: 'u',
      before: { ID: 1, NAME: 'a', CODE: 'c1', DOC: 'first text' },
      after: { ID: 1, NAME: 'a', CODE: 'c2', DOC: 'first text' },
    },
    {
      op: 'u',
      before: { ID: 1, NAME: 'a', CODE: 'c2', DOC: 'first text' },
      after: { ID: 1, NAME: 'b', CODE: 'c2', DOC: 'first text' },
    },
  ]);
  database.undoFrom = 1n << 62n;
  const insert = database.begin();
  insert.insert('T', 'AAA2', { ID: '2', NAME: 'n', CODE: 'c', DOC: 'gone' });
  insert.commit();
  assert.equal(change((await running.waitFor(4))[3]).after.DOC, '__debezium_unavailable_value');
  const update = database.begin();
  update.update('T', 'AAA2', { NAME: 'm' });
  update.commit();
  await until(() => running.failure !== null || running.records.length > 4);
  assert.match(String(running.failure), /ADD SUPPLEMENTAL LOG DATA \(ALL\) COLUMNS/);
});

test('Oracle captures tables that were created or renamed without a usable DDL event', async (t) => {
  const database = new FakeOracle();
  const running = await capture(t, database, { tableIncludeList: ['APP\\..*'] });
  database.table('A', [ID, NAME]);
  const first = database.begin();
  first.insert('A', 'AAA1', { ID: '1', NAME: 'x' });
  first.commit();
  await running.waitFor(1);
  const table = database.tables.get('A');
  const rename = database.begin();
  rename.ddl('RENAME A TO B;', 'A');
  database.tables.delete('A');
  table.name = 'B';
  database.tables.set('B', table);
  table.columns.push({ name: 'EXTRA', type: 'VARCHAR2', precision: null, scale: null, nullable: true, length: 5 });
  rename.commit();
  const second = database.begin();
  second.insert('B', 'AAA2', { ID: '2', NAME: 'x', EXTRA: 'y' });
  second.commit();
  const records = await running.waitFor(2);
  assert.deepEqual(records.map((record) => record.topic), ['server.APP.A', 'server.APP.B']);
  assert.deepEqual(change(records[1]).after, { ID: 2, NAME: 'x', EXTRA: 'y' });
  const renamed = (await running.history.load()).filter(({ ddl }) => ddl?.startsWith('RENAME'));
  assert.deepEqual(renamed.flatMap(({ tableChanges }) => tableChanges.map(({ type, id }) => `${type} ${id}`)), [
    'DROP "APP"."A"', 'CREATE "APP"."B"',
  ]);
});

test('Oracle counts only captured changes against maxTransactionEvents', async (t) => {
  const database = new FakeOracle();
  database.table('T', [ID, NAME]);
  database.table('BULK', [ID, NAME]);
  const running = await capture(t, database, { tableIncludeList: ['APP\\.T'], maxTransactionEvents: 2 });
  const transaction = database.begin();
  for (let id = 1; id <= 5; id++) transaction.insert('BULK', `AAB${id}`, { ID: String(id), NAME: 'x' });
  transaction.insert('T', 'AAA1', { ID: '1', NAME: 'x' });
  transaction.commit();
  assert.equal((await running.waitFor(1)).length, 1);
});

test('Oracle hands over from the snapshot without losing transactions that were open', async (t) => {
  const database = new FakeOracle();
  database.table('T', [ID, NAME]);
  const committed = database.begin();
  committed.insert('T', 'AAA1', { ID: '1', NAME: 'committed' });
  committed.commit();
  const open = database.begin();
  open.insert('T', 'AAA2', { ID: '2', NAME: 'open' });
  const racing = database.begin();
  racing.insert('T', 'AAA3', { ID: '3', NAME: 'racing' });
  database.onExecute = (sql) => {
    if (/AS OF SCN/.test(sql) && database.active.has(racing.id)) racing.commit();
  };
  const running = await capture(t, database, { transactionSnapshotBoundaryMode: 'transaction_view_only' });
  await running.waitFor(2);
  open.commit();
  await running.waitFor(3);
  assert.deepEqual((await running.settle()).map((record) => [plain(record.value).op, plain(record.value).after.ID]), [
    ['r', 1], ['c', 3], ['c', 2],
  ]);
});

const SIGNAL_COLUMNS = [
  { name: 'id', type: 'VARCHAR2', length: 64 },
  { name: 'type', type: 'VARCHAR2', length: 32 },
  { name: 'data', type: 'VARCHAR2', length: 2048 },
];

test('Oracle incremental snapshots keep text keys apart and do not cause a new initial snapshot', async (t) => {
  const database = new FakeOracle();
  database.table('T', [{ name: 'CODE', type: 'VARCHAR2', length: 10 }, NAME]);
  database.table('SIGNALS', SIGNAL_COLUMNS);
  const setup = database.begin();
  for (const [index, code] of ['007', '07', '7', '7.0'].entries()) setup.insert('T', `AAA${index}`, { CODE: code, NAME: code });
  setup.commit();
  const store = new StoredOffsetStore();
  const options = { signalDataCollectionList: ['ORCL.APP.SIGNALS'], snapshotMode: 'initial' };
  const first = new Capture(database, options, store);
  await first.start((batch) => batch.some((record) => plain(record.value)?.source.snapshot === 'incremental') ? 'crash' : undefined);
  await first.waitFor(4);
  await until(() => database.minedRanges.length > 0);
  const signal = database.begin();
  signal.insert('SIGNALS', 'SIG1', {
    id: 'one', type: 'execute-snapshot', data: JSON.stringify({ type: 'INCREMENTAL', 'data-collections': ['APP.T'] }),
  });
  signal.commit();
  await until(() => first.failure !== null || first.controller.signal.aborted);
  await first.stop();
  assert.equal(first.failure, null);
  const values = first.records.map((record) => plain(record.value));
  assert.deepEqual(values.filter(({ source }) => source.snapshot === 'incremental').map(({ after }) => after.CODE), [
    '007', '07', '7', '7.0',
  ]);

  const second = await capture(t, database, options, store);
  await second.settle();
  assert.deepEqual(second.records.map((record) => plain(record.value).source.snapshot).filter((value) => value === 'true' ||
    value === 'last'), []);
});

// OpenLogReplicator network writer: length-prefixed protobuf responses followed by length-prefixed JSON messages.
class FakeOpenLogReplicator {
  sockets = new Set();
  connections = 0;

  constructor(messages) {
    this.messages = messages;
    this.server = createServer((socket) => {
      this.connections++;
      this.sockets.add(socket);
      socket.on('error', () => undefined);
      let requests = 0;
      let buffered = Buffer.alloc(0);
      socket.on('data', (chunk) => {
        buffered = Buffer.concat([buffered, chunk]);
        while (buffered.length >= 4 && buffered.length >= buffered.readUInt32LE(0) + 4) {
          buffered = buffered.subarray(buffered.readUInt32LE(0) + 4);
          requests++;
          if (requests === 1) socket.write(frame(Buffer.from([8, 0])));
          if (requests === 2) {
            socket.write(frame(Buffer.from([8, 4])));
            void this.serve(socket, this.connections);
          }
        }
      });
    });
  }

  async listen() {
    await new Promise((resolve) => this.server.listen(0, '127.0.0.1', resolve));
    return this.server.address().port;
  }

  async serve(socket, connection) {
    for (const message of this.messages) {
      if (socket.destroyed) return;
      if (typeof message === 'function') await message(socket, connection);
      else socket.write(frame(Buffer.from(JSON.stringify(message, (_key, value) => value))));
    }
  }

  close() {
    for (const socket of this.sockets) socket.destroy();
    return new Promise((resolve) => this.server.close(resolve));
  }
}

function frame(payload) {
  const length = Buffer.alloc(4);
  length.writeUInt32LE(payload.length);
  return Buffer.concat([length, payload]);
}

function olrTransaction(xid, scn, changes, messageIndex = (index) => index + 1) {
  const common = { scn, tm: 1_798_000_000_000, c_scn: scn, xid, db: 'ORCL' };
  return [
    { ...common, c_idx: 0, payload: [{ op: 'begin' }] },
    ...Object.values(Object.groupBy(changes.map((payload, index) => ({ payload, index: messageIndex(index) })), ({ index }) => index))
      .map((group) => ({ ...common, c_idx: group[0].index, payload: group.map(({ payload }) => payload) })),
    { ...common, c_idx: 1_000, payload: [{ op: 'commit' }] },
  ];
}

function olrInsert(id, after = {}) {
  return { op: 'c', schema: { owner: 'APP', table: 'T' }, rid: `AAA${id}`, after: { ID: id, ...after } };
}

async function captureOlr(t, database, messages, options = {}, store = new StoredOffsetStore()) {
  const server = new FakeOpenLogReplicator(messages);
  const port = await server.listen();
  const running = new Capture(database, {
    connectionAdapter: 'OLR',
    openLogReplicator: { source: 'ORCL', host: '127.0.0.1', port },
    snapshotMode: 'no_data',
    ...options,
  }, store);
  t.after(async () => {
    await running.stop();
    await server.close();
  });
  return { running, server };
}

test('Oracle OLR reads a message that arrives in several network packets', async (t) => {
  const database = new FakeOracle();
  database.table('T', [ID, NAME]);
  const [begin, insert, commit] = olrTransaction('1.2.3', 5_000, [olrInsert(1, { NAME: 'x'.repeat(300_000) })]);
  const { running } = await captureOlr(t, database, [begin, async (socket) => {
    const bytes = frame(Buffer.from(JSON.stringify(insert)));
    for (const [start, end] of [[0, 2], [2, 50], [50, 200_000], [200_000, bytes.length]]) {
      socket.write(bytes.subarray(start, end));
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
  }, commit]);
  await running.start();
  assert.equal(change((await running.waitFor(1))[0]).after.NAME.length, 300_000);
});

test('Oracle OLR reconnects and continues where the connection broke', async (t) => {
  const database = new FakeOracle();
  database.table('T', [ID, NAME]);
  let dropped = false;
  const { running, server } = await captureOlr(t, database, [
    ...olrTransaction('1.2.3', 5_000, [olrInsert(1)]),
    async (socket) => {
      if (dropped) return;
      dropped = true;
      await until(() => running.records.length === 1);
      socket.destroy();
    },
    ...olrTransaction('1.2.4', 5_010, [olrInsert(2)]),
  ]);
  await running.start();
  await running.waitFor(2);
  assert.deepEqual(running.records.map((record) => plain(record.value).after.ID), [1, 2]);
  assert.equal(server.connections, 2);
});

test('Oracle OLR does not split one message over two offsets', async (t) => {
  const database = new FakeOracle();
  database.table('T', [ID, NAME]);
  const store = new StoredOffsetStore();
  const messages = olrTransaction('1.2.3', 5_000, [1, 2, 3, 4, 5].map((id) => olrInsert(id)), (index) => index < 4 ? 1 : 2);
  const options = { incrementalSnapshotChunkSize: 2 };
  const { running: first } = await captureOlr(t, database, messages, options, store);
  await first.start(() => 'crash');
  await until(() => first.controller.signal.aborted);
  await first.stop();
  const { running: second } = await captureOlr(t, database, messages, options, store);
  await second.start();
  await until(() => first.records.length + second.records.length >= 5 || second.failure !== null);
  assert.deepEqual([...first.records, ...second.records].map((record) => plain(record.value).after.ID), [1, 2, 3, 4, 5]);
});

test('Oracle OLR keeps timestamps exact and completes updates that list only changed columns', async (t) => {
  const database = new FakeOracle();
  database.table('T', [
    ID, NAME,
    { name: 'D', type: 'DATE' },
    { name: 'TS', type: 'TIMESTAMP(9)', scale: 9 },
    { name: 'TZ', type: 'TIMESTAMP(9) WITH TIME ZONE', scale: 9 },
  ]);
  const setup = database.begin();
  const stored = { NAME: 'before', D: '2026-12-23T00:00:00', TS: null, TZ: null };
  setup.insert('T', 'AAA2', { ID: '2', ...stored });
  setup.commit();
  const nanos = 1_700_000_000_123_456_789n;
  const raw = (id) => async (socket) => {
    const [, message] = olrTransaction('1.2.3', 5_000, [olrInsert(id, { D: 1, TS: 2, TZ: `${nanos},Europe/Berlin` })]);
    socket.write(frame(Buffer.from(JSON.stringify(message)
      .replace('"D":1', '"D":1700000000000000000').replace('"TS":2', `"TS":${nanos}`))));
  };
  const [begin, , commit] = olrTransaction('1.2.3', 5_000, [olrInsert(1)]);
  const { running } = await captureOlr(t, database, [begin, raw(1), commit, ...olrTransaction('1.2.4', 5_010, [{
    op: 'u', schema: { owner: 'APP', table: 'T' }, rid: 'AAA2', before: { ID: 2, NAME: 'before' }, after: { ID: 2, NAME: 'after' },
  }])]);
  await running.start();
  const [insert, update] = (await running.waitFor(2)).map(change);
  assert.deepEqual(insert.after, {
    ID: 1, NAME: null, D: 1_700_000_000_000n, TS: nanos, TZ: '2023-11-14T23:13:20.123456789+01:00',
  });
  const date = BigInt(Date.UTC(2026, 11, 23));
  assert.deepEqual(update, {
    op: 'u',
    before: { ID: 2, NAME: 'before', D: date, TS: null, TZ: null },
    after: { ID: 2, NAME: 'after', D: date, TS: null, TZ: null },
  });
});

test('Oracle ignores signals that cannot be carried out, reconnects, and starts each table at its first row', async (t) => {
  const warnings = [];
  const listener = ({ code, message }) => { if (code?.startsWith('DEBEZIUM_')) warnings.push(`${code} ${message}`); };
  process.on('warning', listener);
  t.after(() => process.off('warning', listener));
  const database = new FakeOracle();
  database.redoThreads = 2;
  for (const name of ['A', 'B']) database.table(name, [{ name: 'CODE', type: 'VARCHAR2', length: 10 }, NAME]);
  database.table('SIGNALS', SIGNAL_COLUMNS);
  const setup = database.begin();
  for (let index = 100; index < 900; index++) setup.insert('A', `AAA${index}`, { CODE: `x${index}`, NAME: 'a' });
  for (let index = 1; index <= 5; index++) setup.insert('B', `BBB${index}`, { CODE: `c${index}`, NAME: 'b' });
  setup.commit();
  const running = new Capture(database, {
    signalDataCollectionList: ['ORCL.APP.SIGNALS'], snapshotMode: 'no_data', incrementalSnapshotChunkSize: 2,
  });
  t.after(() => running.stop());
  let stopped = false;
  await running.start((batch) => {
    if (stopped || !batch.some((record) => record.topic.endsWith('.A'))) return;
    stopped = true;
    signal('stop', 'stop-snapshot', ['APP.A']);
  });
  await running.settle();
  const signal = (id, type, tables) => {
    const transaction = database.begin();
    transaction.insert('SIGNALS', `S${id}`, { id, type, data: JSON.stringify({ type: 'INCREMENTAL', 'data-collections': tables }) });
    transaction.commit();
  };
  const reads = (table) => running.records.filter((record) => record.topic.endsWith(`.${table}`)).map((record) => plain(record.value).after.CODE);
  signal('unknown', 'execute-snapshot', ['APP.MISSING']);
  signal('pattern', 'execute-snapshot', ['(']);
  database.failures.push({ pattern: /DESC FETCH FIRST 1/, code: 'ORA-00904' });
  signal('filter', 'execute-snapshot', ['APP.B']);
  await until(() => warnings.length === 4, warnings.join('\n'));
  database.failures.push({ pattern: /FETCH FIRST/, code: 'ORA-03113', disconnect: true });
  signal('good', 'execute-snapshot', ['APP.A', 'APP.B']);
  await until(() => reads('B').length === 5 || running.failure !== null, 'the second table was not read');
  assert.equal(running.failure, null);
  assert.deepEqual(reads('B'), ['c1', 'c2', 'c3', 'c4', 'c5']);
  assert.ok(stopped && reads('A').length < 800);
  assert.deepEqual(warnings.map((warning) => warning.split(' ')[0]),
    ['DEBEZIUM_ORACLE_RAC', 'DEBEZIUM_SIGNAL_IGNORED', 'DEBEZIUM_SIGNAL_IGNORED', 'DEBEZIUM_SNAPSHOT_SKIPPED']);
});

function snapshotWarnings(t) {
  const warnings = [];
  const listener = ({ code, message }) => { if (/^DEBEZIUM_S(?:IGNAL|NAPSHOT)_/.test(code)) warnings.push(message); };
  process.on('warning', listener);
  t.after(() => process.off('warning', listener));
  return warnings;
}

const isPageOf = (statement, table) => statement.includes(`"${table}"`) && /source_row/.test(statement) && !/COUNT|DESC FETCH/.test(statement);

async function incrementalCapture(t, options = {}) {
  const database = new FakeOracle();
  const columns = [{ name: 'CODE', type: 'VARCHAR2', length: 10 }, NAME];
  for (const name of ['A', 'B']) database.table(name, columns);
  database.table('SIGNALS', SIGNAL_COLUMNS);
  const setup = database.begin();
  for (const name of ['A', 'B']) {
    for (let index = 1; index <= 5; index++) setup.insert(name, `${name}AA${index}`, { CODE: `c${index}`, NAME: `n${index}` });
  }
  setup.commit();
  const running = new Capture(database, {
    signalDataCollectionList: ['ORCL.APP.SIGNALS'], snapshotMode: 'no_data', incrementalSnapshotChunkSize: 2, ...options,
  });
  t.after(() => running.stop());
  await running.start();
  await running.settle();
  const signal = (id, type, tables, transaction = database.begin()) => {
    transaction.insert('SIGNALS', `S${id}`, { id, type, data: JSON.stringify({ type: 'INCREMENTAL', 'data-collections': tables }) });
    return transaction;
  };
  const reads = (table, capture = running) => capture.records.filter((record) => record.topic.endsWith(`.${table}`))
    .map((record) => plain(record.value)).filter((value) => value.op === 'r').map((value) => value.after.CODE);
  const rowsOf = async (table, count) => {
    await until(() => running.failure !== null || reads(table).length >= count, `${table}: ${reads(table)}`);
    assert.equal(running.failure, null);
    return reads(table);
  };
  return { database, running, columns, signal, reads, rowsOf };
}

test('Oracle skips tables that fail at their first page or first row or are dropped', async (t) => {
  const warnings = snapshotWarnings(t);
  const customConverters = [{
    configure() {},
    converterFor(field, registration) {
      if (field.name() !== 'NAME') return;
      registration.register(Schema.primitive('string', { optional: true }), (value) => {
        if (value === 'bad') throw new Error('cannot convert');
        return value;
      });
    },
  }];
  const { database, signal, reads, rowsOf, columns } = await incrementalCapture(t, { customConverters });
  database.table('C', columns);
  const rows = database.begin();
  rows.insert('C', 'CAA1', { CODE: 'c1', NAME: null });
  rows.commit();
  let pages = 0;
  database.onExecute = (statement) => {
    if (isPageOf(statement, 'A') && ++pages === 1) throw databaseError('ORA-01476');
  };
  signal('one', 'execute-snapshot', ['APP.A', 'APP.B']).commit();
  assert.deepEqual(await rowsOf('B', 5), ['c1', 'c2', 'c3', 'c4', 'c5']);
  assert.deepEqual(reads('A'), []);
  database.onExecute = (statement) => {
    if (!isPageOf(statement, 'A') || ++pages < 3) return;
    database.tables.delete('A');
    throw databaseError('ORA-00942');
  };
  signal('two', 'execute-snapshot', ['APP.A', 'APP.B']).commit();
  await rowsOf('B', 10);
  assert.deepEqual(reads('A'), ['c1', 'c2']);
  database.onExecute = undefined;
  database.tables.get('B').history.filter(({ row }) => row.CODE === 'c1').forEach((version) => { version.row = { ...version.row, NAME: 'bad' }; });
  signal('three', 'execute-snapshot', ['APP.B', 'APP.C']).commit();
  assert.deepEqual(await rowsOf('C', 1), ['c1']);
  assert.equal(reads('B').length, 10);
  assert.equal(warnings.length, 3);
});

test('Oracle keeps a request that follows a stop, reads new tables, and does not read the last chunk again', async (t) => {
  const warnings = snapshotWarnings(t);
  const { database, running, columns, signal, reads, rowsOf } = await incrementalCapture(t);
  let pages = 0;
  database.onExecute = (statement) => {
    if (!isPageOf(statement, 'A')) return;
    pages++;
    if (pages === 1) signal('again', 'execute-snapshot', ['APP.A'], signal('stop', 'stop-snapshot', ['APP.A'])).commit();
    if (pages !== 2) return;
    database.table('LATE', columns);
    const transaction = database.begin();
    transaction.insert('LATE', 'LAA1', { CODE: 'late', NAME: 'x' });
    transaction.commit();
    signal('late', 'execute-snapshot', ['APP.LATE']).commit();
  };
  signal('one', 'execute-snapshot', ['APP.A']).commit();
  assert.deepEqual(await rowsOf('A', 7), ['c1', 'c2', 'c1', 'c2', 'c3', 'c4', 'c5']);
  assert.deepEqual(await rowsOf('LATE', 1), ['late']);
  database.onExecute = undefined;
  signal('last', 'execute-snapshot', ['APP.B']).commit();
  await rowsOf('B', 5);
  await running.settle();
  await running.stop();
  const restarted = new Capture(database, running.options, running.store, running.history);
  t.after(() => restarted.stop());
  await restarted.start();
  await restarted.settle();
  await restarted.settle();
  assert.deepEqual(reads('B', restarted), []);
  assert.deepEqual(warnings, []);
});
