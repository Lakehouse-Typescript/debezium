import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { createRequire } from 'node:module';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { Schema } from '../dist/index.js';
import { SqlServerSourceConnector } from '../dist/sqlserver/index.js';
import { MemorySchemaHistoryStore } from '../dist/connect/schema-history.js';
import { storedOffset } from '../scripts/fixtures/stored-offsets.mjs';

const mssql = createRequire(import.meta.url)('mssql');
const RESERVED = /^(add|all|alter|and|any|as|asc|authorization|backup|begin|between|break|by|cascade|case|check|close|clustered|coalesce|collate|column|commit|compute|constraint|contains|continue|convert|create|cross|current|cursor|database|declare|default|delete|deny|desc|distinct|drop|else|end|escape|except|exec|execute|exists|exit|external|fetch|file|fillfactor|for|foreign|from|full|function|goto|grant|group|having|holdlock|identity|if|in|index|inner|insert|intersect|into|is|join|key|kill|left|like|merge|national|nocheck|nonclustered|not|null|nullif|of|off|offsets|on|open|option|or|order|outer|over|percent|pivot|plan|precision|primary|print|proc|procedure|public|read|references|replication|restore|return|revert|revoke|right|rollback|rowcount|rule|save|schema|select|set|some|statistics|table|then|to|top|tran|transaction|trigger|truncate|union|unique|update|use|user|values|view|when|where|while|with)$/i;

const lsn = (number) => {
  const bytes = Buffer.alloc(10);
  bytes.writeUInt32BE(number, 4);
  return bytes;
};
const lsnText = (number) => `00000000:${number.toString(16).padStart(8, '0')}:0000`;
const ZERO_LSN = Buffer.alloc(10);

function requestError(message, number, code = 'EREQUEST') {
  return Object.assign(new Error(message), { name: 'RequestError', code, ...(number === undefined ? {} : { number }) });
}

/**
 * A SQL Server with CDC, seen through the `mssql` driver. Statements run in SQLite after the T-SQL spelling is
 * translated, so predicates, joins and ordering are really evaluated.
 */
class FakeSqlServer {
  constructor(database = 'inventory') {
    this.database = database;
    this.sqlite = new DatabaseSync(':memory:');
    this.tables = new Map();
    this.instances = new Map();
    this.nextObjectId = 100;
    this.statements = [];
    this.failures = [];
    this.pools = new Set();
    this.serverUtcOffsetMinutes = 0;
    for (const schema of ['sys', 'cdc', 'dbo']) this.sqlite.exec(`ATTACH ':memory:' AS ${schema}`);
    this.sqlite.exec(`
      CREATE TABLE sys.databases (database_id INTEGER, is_cdc_enabled INTEGER);
      INSERT INTO sys.databases VALUES (1, 1);
      CREATE TABLE sys.schemas (schema_id INTEGER, name TEXT);
      INSERT INTO sys.schemas VALUES (1, 'dbo');
      CREATE TABLE sys.tables (object_id INTEGER, name TEXT, schema_id INTEGER);
      CREATE TABLE sys.columns (object_id INTEGER, column_id INTEGER, name TEXT, user_type_id INTEGER, system_type_id INTEGER,
        max_length INTEGER, precision INTEGER, scale INTEGER, collation_name TEXT, is_nullable INTEGER, is_computed INTEGER,
        is_identity INTEGER);
      CREATE TABLE sys.types (user_type_id INTEGER, system_type_id INTEGER, name TEXT);
      CREATE TABLE sys.indexes (object_id INTEGER, index_id INTEGER, is_primary_key INTEGER);
      CREATE TABLE sys.index_columns (object_id INTEGER, index_id INTEGER, column_id INTEGER, key_ordinal INTEGER);
      CREATE TABLE sys.default_constraints (parent_object_id INTEGER, parent_column_id INTEGER, definition TEXT);
      CREATE TABLE sys.extended_properties (class INTEGER, major_id INTEGER, minor_id INTEGER, name TEXT, value TEXT);
      CREATE TABLE cdc.change_tables (object_id INTEGER, source_object_id INTEGER, capture_instance TEXT, start_lsn BLOB,
        create_date TEXT);
      CREATE TABLE cdc.captured_columns (object_id INTEGER, column_name TEXT, column_id INTEGER, column_ordinal INTEGER);
      CREATE TABLE cdc.lsn_time_mapping (start_lsn BLOB, tran_begin_time TEXT, tran_end_time TEXT, tran_id BLOB);
      CREATE TABLE cdc.ddl_history (source_object_id INTEGER, object_id INTEGER, required_column_update INTEGER, ddl_lsn BLOB);
    `);
    this.types = new Map();
    for (const [id, name] of [[34, 'image'], [35, 'text'], [36, 'uniqueidentifier'], [40, 'date'], [41, 'time'],
      [42, 'datetime2'], [43, 'datetimeoffset'], [48, 'tinyint'], [52, 'smallint'], [56, 'int'], [58, 'smalldatetime'],
      [60, 'money'], [61, 'datetime'], [62, 'float'], [104, 'bit'], [106, 'decimal'], [127, 'bigint'], [165, 'varbinary'],
      [167, 'varchar'], [173, 'binary'], [231, 'nvarchar'], [241, 'xml']]) {
      this.addType(name, id, id);
    }
    this.addType('hierarchyid', 128, 240);
    this.sqlite.function('fn_increment', (value) => {
      const next = Buffer.from(value);
      next.writeUInt16BE(next.readUInt16BE(8) + 1, 8);
      return next;
    });
    this.sqlite.function('fn_dateadd_minutes', (minutes, date) => date === null
      ? null : new Date(Date.parse(date) + minutes * 60_000).toISOString());
    this.sqlite.function('fn_word_sort', (value) => typeof value === 'string' ? value.replaceAll('-', '') : value);
    this.sqlite.function('fn_todatetimeoffset', (date, offset) => date === null
      ? null : new Date(Date.parse(date) - offset * 60_000).toISOString());
  }

  addType(name, userTypeId, systemTypeId) {
    this.types.set(name, { userTypeId, systemTypeId });
    this.sqlite.prepare('INSERT INTO sys.types VALUES (?, ?, ?)').run(userTypeId, systemTypeId, name);
  }

  addColumnMetadata(objectId, columnId, column) {
    const type = this.types.get(column.type);
    this.sqlite.prepare('INSERT INTO sys.columns VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)').run(
      objectId, columnId, column.name, type.userTypeId, type.systemTypeId, column.maxLength ?? 4, column.precision ?? 10,
      column.scale ?? 0, column.collation ?? null, column.nullable === true ? 1 : 0, column.computed === true ? 1 : 0,
      column.identity === true ? 1 : 0,
    );
  }

  createTable(name, columns, rows = [], schema = 'dbo') {
    const objectId = this.nextObjectId++;
    if (schema !== 'dbo') {
      this.sqlite.exec(`ATTACH ':memory:' AS ${quote(schema)}`);
      this.sqlite.prepare('INSERT INTO sys.schemas VALUES (?, ?)').run(objectId, schema);
    }
    const table = { objectId, name, schema, columns: columns.map((column) => ({ ...column })) };
    this.tables.set(name, table);
    this.sqlite.prepare('INSERT INTO sys.tables VALUES (?, ?, ?)').run(objectId, name, schema === 'dbo' ? 1 : objectId);
    const keys = columns.filter((column) => column.key !== undefined);
    if (keys.length > 0) this.sqlite.prepare('INSERT INTO sys.indexes VALUES (?, 1, 1)').run(objectId);
    columns.forEach((column, index) => {
      this.addColumnMetadata(objectId, index + 1, column);
      if (column.key !== undefined) {
        this.sqlite.prepare('INSERT INTO sys.index_columns VALUES (?, 1, ?, ?)').run(objectId, index + 1, column.key);
      }
      if (column.default !== undefined) {
        this.sqlite.prepare('INSERT INTO sys.default_constraints VALUES (?, ?, ?)').run(objectId, index + 1, column.default);
      }
    });
    this.sqlite.exec(`CREATE TABLE ${quote(schema)}.${quote(name)} (${columns.map(sqliteColumn).join(', ')})`);
    for (const row of rows) this.insertRow(`${quote(schema)}.${quote(name)}`, row);
    return table;
  }

  insertRow(target, row) {
    const names = Object.keys(row);
    this.sqlite.prepare(`INSERT INTO ${target} (${names.map(quote).join(', ')}) VALUES (${names.map(() => '?').join(', ')})`)
      .run(...names.map((name) => bindable(row[name])));
  }

  enableCdc(name, startLsn, { instance = `dbo_${name}`, columns, createDate = '2026-01-01T00:00:00.000Z' } = {}) {
    const table = this.tables.get(name);
    const objectId = this.nextObjectId++;
    const captured = table.columns.filter((column) => !column.gone && (columns === undefined || columns.includes(column.name)))
      .map((column) => ({ ...column }));
    this.instances.set(instance, { objectId, table, columns: captured });
    this.sqlite.prepare('INSERT INTO cdc.change_tables VALUES (?, ?, ?, ?, ?)')
      .run(objectId, table.objectId, instance, startLsn === null ? null : lsn(startLsn), createDate);
    captured.forEach((column, index) => {
      this.addColumnMetadata(objectId, index + 6, { ...column, nullable: true });
      this.sqlite.prepare('INSERT INTO cdc.captured_columns VALUES (?, ?, ?, ?)')
        .run(objectId, column.name, table.columns.findIndex((candidate) => candidate.name === column.name) + 1, index + 1);
    });
    this.sqlite.exec(`CREATE TABLE cdc.${quote(`${instance}_CT`)} ("__$start_lsn" BLOB, "__$seqval" BLOB, "__$operation" INTEGER, ` +
      `"__$command_id" INTEGER, ${captured.map(sqliteColumn).join(', ')})`);
  }

  disableCdc(instance) {
    const { objectId } = this.instances.get(instance);
    this.sqlite.exec(`DROP TABLE cdc.${quote(`${instance}_CT`)}; DELETE FROM cdc.change_tables WHERE object_id = ${objectId};
      DELETE FROM cdc.captured_columns WHERE object_id = ${objectId}; DELETE FROM sys.columns WHERE object_id = ${objectId}`);
    this.instances.delete(instance);
  }

  dropColumn(name, columnName) {
    const table = this.tables.get(name);
    table.columns.find((column) => column.name === columnName).gone = true;
    this.sqlite.prepare('DELETE FROM sys.columns WHERE object_id = ? AND name = ?').run(table.objectId, columnName);
    this.sqlite.exec(`ALTER TABLE dbo.${quote(name)} DROP COLUMN ${quote(columnName)}`);
  }

  addColumn(name, column) {
    const table = this.tables.get(name);
    table.columns.push(column);
    this.addColumnMetadata(table.objectId, table.columns.length, column);
    this.sqlite.exec(`ALTER TABLE dbo.${quote(name)} ADD COLUMN ${sqliteColumn(column)}`);
  }

  /** The capture job writes a committed transaction to every capture instance that existed at that LSN. */
  commit(number, changes, { time = '2026-01-02T00:00:00.000Z', empty = false } = {}) {
    this.sqlite.prepare('INSERT INTO cdc.lsn_time_mapping VALUES (?, ?, ?, ?)')
      .run(lsn(number), time, time, empty ? Buffer.from([0]) : Buffer.from([1]));
    changes.forEach((change, index) => {
      const table = this.tables.get(change.table);
      for (const [instance, capture] of this.instances) {
        if (capture.table !== table) continue;
        const { start_lsn: startLsn } = this.sqlite.prepare('SELECT start_lsn FROM cdc.change_tables WHERE object_id = ?').get(capture.objectId);
        if (startLsn === null || Buffer.compare(Buffer.from(startLsn), lsn(number)) > 0) continue;
        const rows = change.update === undefined
          ? [[change.delete === undefined ? 2 : 1, change.delete ?? change.insert]]
          : [[3, change.update[0]], [4, change.update[1]]];
        for (const [operation, row] of rows) {
          this.insertRow(`cdc.${quote(`${instance}_CT`)}`, {
            __$start_lsn: lsn(number),
            __$seqval: lsn(change.seqval ?? number * 1000 + index),
            __$operation: operation,
            __$command_id: change.command ?? index + 1,
            ...Object.fromEntries(capture.columns.map((column) => [column.name, row[column.name] ?? null])),
          });
        }
      }
    });
  }

  cleanup(watermark) {
    for (const [instance] of this.instances) {
      this.sqlite.prepare(`DELETE FROM cdc.${quote(`${instance}_CT`)} WHERE "__$start_lsn" < ?`).run(lsn(watermark));
    }
    this.sqlite.prepare('DELETE FROM cdc.lsn_time_mapping WHERE start_lsn < ?').run(lsn(watermark));
    this.sqlite.prepare('UPDATE cdc.change_tables SET start_lsn = ? WHERE start_lsn < ?').run(lsn(watermark), lsn(watermark));
  }

  columnTypes() {
    return new Map([...this.tables.values()].flatMap((table) => table.columns.map((column) => [column.name, column.type])));
  }

  run(statement, inputs) {
    this.statements.push(statement);
    const failure = this.failures.find((candidate) => candidate.matches.test(statement) && candidate.times > 0);
    if (failure !== undefined) {
      failure.times--;
      throw failure.error();
    }
    const translated = this.translate(statement, inputs);
    let prepared;
    try {
      prepared = this.sqlite.prepare(translated);
      const parameters = Object.fromEntries([...inputs].filter(([name]) => new RegExp(`@${name}\\b`).test(translated))
        .map(([name, value]) => [name, bindable(value)]));
      if (!/^\s*(?:SELECT|WITH)\b/i.test(translated)) {
        const signal = { id: parameters.signal_id, type: parameters.signal_type ?? null, data: parameters.signal_data ?? null };
        const name = /"dbo"\."([^"]+)"/.exec(translated)[1];
        prepared.run(parameters);
        const { number } = this.sqlite.prepare('SELECT MAX(start_lsn) AS number FROM cdc.lsn_time_mapping').get();
        this.commit((number === null ? 10 : Buffer.from(number).readUInt32BE(4)) + 1, [{ table: name, insert: signal }]);
        return [];
      }
      const types = this.columnTypes();
      // Node 22.15 exposes SQLite rows as objects only.
      if (!prepared.setReturnArrays || !prepared.columns) {
        return prepared.all(parameters).map(row => Object.fromEntries(
          Object.entries(row).map(([name, value]) => [name, driverValue(name, value, types.get(name))]),
        ));
      }
      prepared.setReturnArrays(true);
      const names = prepared.columns().map((column) => column.name);
      return prepared.all(parameters).map((values) => {
        const row = {};
        values.forEach((value, index) => {
          const name = names[index];
          const converted = driverValue(name, value, types.get(name));
          if (!Object.hasOwn(row, name)) row[name] = converted;
          else if (Array.isArray(row[name])) row[name].push(converted);
          else row[name] = [row[name], converted];
        });
        return row;
      });
    } catch (error) {
      const missingTable = /no such table: (\S+)/.exec(error.message);
      if (missingTable !== null) throw requestError(`Invalid object name '${missingTable[1]}'.`, 208);
      const missingColumn = /no such column: (\S+)/.exec(error.message);
      if (missingColumn !== null) throw requestError(`Invalid column name '${missingColumn[1]}'.`, 207);
      throw requestError(`${error.message}: ${translated}`, 102);
    }
  }

  translate(statement, inputs) {
    const alias = [...statement.matchAll(/\bAS ([A-Za-z_]+)\b(?!\()/g)].map((match) => match[1])
      .find((name) => RESERVED.test(name));
    if (alias !== undefined) throw requestError(`Incorrect syntax near the keyword '${alias}'.`, 156);
    let sql = statement.replace(/\[((?:[^\]]|\]\])*)\]/g, (_match, name) => quote(name.replaceAll(']]', ']')));
    sql = sql.replaceAll(`${quote(this.database)}.`, '')
      .replace(/ WITH \((?:NOLOCK|TABLOCKX, HOLDLOCK)\)/g, '')
      .replace(/ OPTION\(RECOMPILE\)/g, '')
      .replace(/N'/g, "'")
      .replace(/DB_ID\(\)/g, '1')
      .replace(/COUNT_BIG\(/g, 'COUNT(')
      .replace(/sys\.fn_cdc_get_max_lsn\(\)/g, '(SELECT MAX(start_lsn) FROM cdc.lsn_time_mapping)')
      .replace(/sys\.fn_cdc_increment_lsn\(/g, 'fn_increment(')
      .replace(/sys\.fn_cdc_get_min_lsn\(@capture_instance\)/g,
        "COALESCE((SELECT start_lsn FROM cdc.change_tables WHERE capture_instance = @capture_instance), x'00000000000000000000')")
      .replace(/DATEADD\(minute, /g, 'fn_dateadd_minutes(')
      .replace(/DATEPART\(TZOFFSET, SYSDATETIMEOFFSET\(\)\)/g, String(this.serverUtcOffsetMinutes))
      .replace(/TODATETIMEOFFSET\(/g, 'fn_todatetimeoffset(')
      .replace(/CONVERT\(varchar\(100\), ([^,]+), 126\)/g, 'CAST($1 AS TEXT)')
      .replace(/ AS nvarchar\(max\)\)/g, ' AS TEXT)')
      .replace(/ AS hierarchyid\)/g, ' AS BLOB)')
      .replace(/FROM "cdc"\."fn_cdc_get_all_changes_([^"]+)"\(@from_lsn, @to_lsn, 'all update old'\)/g, (_match, instance) => {
        const capture = this.sqlite.prepare('SELECT start_lsn FROM cdc.change_tables WHERE capture_instance = ?').get(instance);
        const maximum = this.sqlite.prepare('SELECT MAX(start_lsn) AS lsn FROM cdc.lsn_time_mapping').get().lsn;
        const [from, to] = [Buffer.from(inputs.get('from_lsn')), Buffer.from(inputs.get('to_lsn'))];
        if (Buffer.compare(from, Buffer.from(capture.start_lsn)) < 0 || Buffer.compare(from, to) > 0 ||
          Buffer.compare(to, Buffer.from(maximum)) > 0) {
          throw requestError('An insufficient number of arguments were supplied for the procedure or function ' +
            'cdc.fn_cdc_get_all_changes_ ... .', 313);
        }
        return `FROM "cdc".${quote(`${instance}_CT`)}`;
      });
    // Unicode rules sort words without their hyphens, SQL collations do not (documented in "Collation and Unicode support").
    for (const table of this.tables.values()) {
      for (const column of table.columns) {
        if (!column.collation?.startsWith('SQL_') || column.type !== 'varchar') continue;
        sql = sql.replace(new RegExp(`(source_row\\."${column.name}") ([<>=]) (@\\w+)`, 'g'), 'fn_word_sort($1) $2 fn_word_sort($3)');
      }
    }
    sql = sql.replace(/CAST\((@\w+) COLLATE \w+ AS varchar\(\w+\)\)/g, '$1');
    const inner = /\(SELECT TOP \(@transaction_limit\) ([^()]*)\)/.exec(sql);
    if (inner !== null) sql = sql.replace(inner[0], `(SELECT ${inner[1]} LIMIT @transaction_limit)`);
    const top = /^SELECT TOP \(([^)]+)\) /.exec(sql);
    if (top !== null) sql = `SELECT ${sql.slice(top[0].length)} LIMIT ${top[1]}`;
    return sql.replace(/ OFFSET @offset ROWS FETCH NEXT @fetch_size ROWS ONLY$/, ' LIMIT @fetch_size OFFSET @offset');
  }

  install(t) {
    const server = this;
    const original = mssql.ConnectionPool;
    mssql.ConnectionPool = class extends FakePool {
      constructor(config) {
        super(server, config);
      }
    };
    t.after(() => {
      mssql.ConnectionPool = original;
    });
    return this;
  }
}

class FakePool extends EventEmitter {
  constructor(server, config) {
    super();
    this.server = server;
    // The driver writes its defaults into the configuration object it is given.
    config.port = config.port || 1433;
    config.options = config.options || {};
    config.options.instanceName = undefined;
    this.config = config;
    this.openTransactions = new Set();
    // One connection serves the whole pool here. Its level outlives the transaction that set it.
    this.isolationLevel = mssql.ISOLATION_LEVEL.READ_COMMITTED;
    server.pools.add(this);
  }

  async connect() {
    this.connected = true;
    return this;
  }

  async close() {
    this.connected = false;
    // tarn waits for every borrowed connection before the pool closes.
    while (this.openTransactions.size > 0) await delay(5);
  }

  request() {
    return new FakeRequest(this);
  }

  transaction() {
    const pool = this;
    const transaction = {
      activeRequest: null,
      begin: async (isolationLevel = mssql.ISOLATION_LEVEL.READ_COMMITTED) => {
        pool.openTransactions.add(transaction);
        pool.isolationLevel = isolationLevel;
      },
      commit: async () => transaction.end(),
      rollback: async () => transaction.end(),
      end() {
        if (transaction.activeRequest !== null) throw requestError('There is a request in progress.', undefined, 'EREQINPROG');
        if (!pool.openTransactions.delete(transaction)) throw requestError('Transaction has not begun.', undefined, 'ENOTBEGUN');
      },
      request: () => new FakeRequest(pool, transaction),
    };
    return transaction;
  }
}

class FakeRequest extends EventEmitter {
  constructor(pool, transaction = null) {
    super();
    this.pool = pool;
    this.transaction = transaction;
    this.inputs = new Map();
    this.stream = false;
    this.paused = false;
    this.canceled = false;
  }

  input(name, value) {
    this.inputs.set(name, value);
    return this;
  }

  cancel() {
    this.canceled = true;
    this.wake?.();
  }

  pause() {
    this.paused = true;
    return true;
  }

  resume() {
    this.paused = false;
    this.wake?.();
    return true;
  }

  async batch(statement) {
    const [, level] = /^SET TRANSACTION ISOLATION LEVEL ([A-Z ]+)$/.exec(statement);
    if (this.transaction !== null && !this.pool.openTransactions.has(this.transaction)) {
      throw requestError('Transaction has not begun.', undefined, 'ENOTBEGUN');
    }
    this.pool.isolationLevel = mssql.ISOLATION_LEVEL[level.replaceAll(' ', '_')];
    return { recordset: undefined };
  }

  async query(statement) {
    if (!this.pool.connected) throw requestError('Connection is closed.', undefined, 'ECONNCLOSED');
    if (this.transaction !== null) {
      if (this.transaction.activeRequest !== null) throw requestError('There is another request in progress.', undefined, 'EREQINPROG');
      this.transaction.activeRequest = this;
    }
    try {
      await delay(0);
      const cancelled = () => requestError('Canceled.', undefined, 'ECANCEL');
      if (!this.stream) {
        if (this.canceled) throw cancelled();
        return { recordset: this.pool.server.run(statement, this.inputs) };
      }
      try {
        for (const row of this.pool.server.run(statement, this.inputs)) {
          while (this.paused && !this.canceled) {
            await new Promise((resolve) => {
              this.wake = resolve;
            });
          }
          if (this.canceled) throw cancelled();
          this.emit('row', row);
        }
      } catch (error) {
        this.emit('error', error);
      }
      this.emit('done', {});
      return { recordset: undefined };
    } finally {
      if (this.transaction !== null) this.transaction.activeRequest = null;
    }
  }
}

function quote(name) {
  return `"${name.replaceAll('"', '""')}"`;
}

function sqliteColumn(column) {
  const type = ['int', 'bigint', 'smallint', 'tinyint', 'bit'].includes(column.type)
    ? 'INTEGER' : ['varbinary', 'binary', 'image', 'hierarchyid'].includes(column.type) ? 'BLOB' : column.type === 'float' ? 'REAL' : 'TEXT';
  return `${quote(column.name)} ${type}`;
}

function bindable(value) {
  if (value === undefined) return null;
  if (typeof value === 'boolean') return value ? 1 : 0;
  return value;
}

function driverValue(name, value, type) {
  if (value === null) return null;
  if (/^(enabled|nullable|computed|is_nullable|is_computed|is_identity|identity)$/.test(name) || type === 'bit') return value === 1;
  if (value instanceof Uint8Array) return Buffer.from(value);
  if (/tran_end_time$/.test(name)) return new Date(value);
  if (type === 'bigint') return String(value);
  return value;
}

const orderColumns = [
  { name: 'id', type: 'int', key: 1 },
  { name: 'name', type: 'nvarchar', maxLength: 100, nullable: true },
];

function ordersServer(t, rows = [], columns = orderColumns) {
  const server = new FakeSqlServer().install(t);
  server.createTable('orders', columns, rows);
  server.enableCdc('orders', 1);
  return server;
}

function connectorOptions(options = {}) {
  return {
    connection: { server: 'localhost', database: 'inventory', user: 'app', password: 'test' },
    topicPrefix: 'server1',
    includeSchemaChanges: false,
    reconnect: { initialDelayMs: 1, maxDelayMs: 5 },
    ...options,
  };
}

/** Runs the task as the source worker does: a batch is committed, and its offset stored, before the next poll. */
class TaskRun {
  constructor(t, options, offsets) {
    this.offsets = offsets;
    this.records = [];
    this.errors = [];
    this.abort = new AbortController();
    this.connector = new SqlServerSourceConnector(connectorOptions(options));
    this.task = this.connector.taskFactory().create();
    t.after(() => this.stop());
  }

  async start() {
    await this.connector.start({}, {});
    await this.task.start({}, {
      config: {},
      signal: this.abort.signal,
      offsets: { getOffset: async () => storedOffset(this.offsets.value) },
      requestTaskReconfiguration() {},
      raiseError: (error) => this.errors.push(error),
    });
    this.polling = this.poll().catch((error) => {
      if (!this.stopped) this.errors.push(error);
    });
    return this;
  }

  async poll() {
    while (!this.stopped) {
      const batch = await this.task.poll();
      if (batch === null) return;
      for (const record of batch) {
        if (this.commitLimit !== undefined && this.records.length >= this.commitLimit) return;
        this.records.push(record);
        await this.task.commitRecord(record);
        this.offsets.value = JSON.parse(JSON.stringify(record.sourceOffset));
      }
      await this.task.commit();
    }
  }

  async until(predicate, message = 'the expected records') {
    const deadline = Date.now() + 10_000;
    while (!predicate(this.records)) {
      if (this.errors.length > 0) throw this.errors[0];
      if (Date.now() > deadline) assert.fail(`Timed out waiting for ${message}; got ${JSON.stringify(this.records.map(summary))}`);
      await delay(5);
    }
    return this.records;
  }

  async stop() {
    if (this.stopped) return;
    this.stopped = true;
    this.abort.abort(new Error('test finished'));
    await this.task.stop();
    await this.polling;
  }
}

const start = (t, options = {}, offsets = { value: null }) => new TaskRun(t, options, offsets).start();
const plain = (value) => value === null || value === undefined ? null
  : Object.fromEntries(value.schema.fields.map((field) => [field.name, value.get(field.name)]));
const dataRecords = (records) => records.filter((record) => record.value === null || record.valueSchema?.name?.endsWith('.Envelope'));
function summary(record) {
  if (record.value === null) return 'tombstone';
  if (!record.valueSchema.name.endsWith('.Envelope')) return record.valueSchema.name;
  const row = record.value.get('after') ?? record.value.get('before');
  return `${record.value.get('op')}:${row.get('id')}`;
}
const summaries = (records) => dataRecords(records).map(summary);
const row = (id, name = `order ${id}`) => ({ id, name });

const signalColumns = [
  { name: 'id', type: 'varchar', maxLength: 64, key: 1 },
  { name: 'type', type: 'varchar', maxLength: 32 },
  { name: 'data', type: 'varchar', maxLength: 2048, nullable: true },
];

test('SQL Server connector starts, snapshots and streams with valid T-SQL', async (t) => {
  const server = ordersServer(t, [row(1)], [{ ...orderColumns[0], identity: true }, orderColumns[1]]);
  server.commit(5, []);
  const run = await start(t, { includeSchemaChanges: true });
  await run.until((records) => summaries(records).length === 1, 'the snapshot');
  server.commit(6, [{ table: 'orders', insert: row(2) }]);
  await run.until((records) => summaries(records).length === 2, 'the change');

  const columns = run.records[0].value.get('tableChanges')[0].get('table').get('columns');
  assert.deepEqual(columns.map((column) => [column.get('name'), column.get('autoIncremented')]), [['id', true], ['name', false]]);
  assert.deepEqual(summaries(run.records), ['r:1', 'c:2']);
  assert.equal(dataRecords(run.records)[1].value.get('source').get('commit_lsn'), lsnText(6));
});

test('SQL Server columns may have the names of CDC metadata, and brackets', async (t) => {
  const server = ordersServer(t, [], [orderColumns[0],
    ...['operation', 'seqval', 'start_lsn', 'command_id', 'tran_end_time', 'odd ] name'].map((name) => (
      { name, type: 'nvarchar', maxLength: 40, nullable: true }))]);
  server.commit(5, []);
  const run = await start(t, { snapshotMode: 'no_data' });
  await delay(20);
  const insert = { id: 2, operation: 'sell', seqval: 'a', start_lsn: 'b', command_id: 'c', tran_end_time: null, 'odd ] name': 'd' };
  server.commit(6, [{ table: 'orders', insert }]);
  await run.until((records) => summaries(records).length === 1);
  assert.deepEqual(plain(dataRecords(run.records)[0].value.get('after')), insert);
});

test('SQL Server index descriptions do not duplicate the described columns', async (t) => {
  const server = ordersServer(t, [row(1)]);
  // Class 7 describes an index: its minor_id is an index id that can equal a column id.
  server.sqlite.exec("INSERT INTO sys.extended_properties VALUES (7, 100, 1, 'MS_Description', 'an index'), (1, 100, 1, 'MS_Description', 'a column')");
  server.commit(5, []);
  const run = await start(t, { includeSchemaChanges: true, includeSchemaComments: true });
  await run.until((records) => summaries(records).length === 1);
  const columns = run.records[0].value.get('tableChanges')[0].get('table').get('columns');
  assert.deepEqual(columns.map((column) => [column.get('name'), column.get('comment')]), [['id', 'a column'], ['name', null]]);
});

test('SQL Server alias types use the schema of their base type', async (t) => {
  const server = new FakeSqlServer().install(t);
  server.addType('Price', 300, 106);
  server.addType('Moment', 301, 42);
  server.createTable('orders', [orderColumns[0], { name: 'price', type: 'Price', precision: 20, scale: 4 },
    { name: 'at', type: 'Moment', scale: 6 }], [{ id: 1, price: '12345678901234.5678', at: '2026-01-02T03:04:05.123456' }]);
  server.enableCdc('orders', 1);
  server.commit(5, []);
  const run = await start(t);
  const [read] = await run.until((records) => records.length === 1);
  const after = read.value.get('after');
  assert.equal(after.schema.field('price').schema.name, 'org.apache.kafka.connect.data.Decimal');
  assert.equal(BigInt(`0x${after.get('price').toString('hex')}`), 123456789012345678n);
  assert.equal(after.get('at'), BigInt(Date.parse('2026-01-02T03:04:05.000Z')) * 1000n + 123456n);
});

test('SQL Server temporal, xml and hierarchyid values keep their precision and Debezium types', async (t) => {
  const columns = [
    ['id', 'int', 0, 1, 'int32', undefined, 1],
    ['time3', 'time', 3, '03:04:05.678', 'int32', 'io.debezium.time.Time', 11_045_678],
    ['time6', 'time', 6, '03:04:05.678901', 'int64', 'io.debezium.time.MicroTime', 11_045_678_901n],
    ['time7', 'time', 7, '03:04:05.6789012', 'int64', 'io.debezium.time.NanoTime', 11_045_678_901_200n],
    ['dt', 'datetime', 3, '1969-12-31T23:59:59.997', 'int64', 'io.debezium.time.Timestamp', -3n],
    ['small', 'smalldatetime', 0, '1970-01-01T00:01:00', 'int64', 'io.debezium.time.Timestamp', 60_000n],
    ['dt3', 'datetime2', 3, '1970-01-01T00:00:01.5', 'int64', 'io.debezium.time.Timestamp', 1_500n],
    ['dt6', 'datetime2', 6, '1970-01-01T00:00:01.000001', 'int64', 'io.debezium.time.MicroTimestamp', 1_000_001n],
    ['dt7', 'datetime2', 7, '1970-01-01T00:00:01.0000001', 'int64', 'io.debezium.time.NanoTimestamp', 1_000_000_100n],
    ['dt7max', 'datetime2', 7, '9999-12-31T23:59:59.9999999', 'int64', 'io.debezium.time.NanoTimestamp', 2n ** 63n - 1n],
    ['document', 'xml', 0, '<a/>', 'string', 'io.debezium.data.Xml', '<a/>'],
    ['node', 'hierarchyid', 0, Buffer.from([0x58]), 'bytes', undefined, Buffer.from([0x58])],
  ];
  const server = new FakeSqlServer().install(t);
  server.createTable('orders', columns.map(([name, type, scale]) => ({ name, type, scale, ...(name === 'id' ? { key: 1 } : {}) })),
    [Object.fromEntries(columns.map(([name, , , value]) => [name, value]))]);
  server.enableCdc('orders', 1);
  server.commit(5, []);
  const run = await start(t);
  const [read] = await run.until((records) => records.length === 1);
  const after = read.value.get('after');
  for (const [name, , , , type, logicalName, expected] of columns) {
    assert.equal(after.schema.field(name).schema.type, type, name);
    assert.equal(after.schema.field(name).schema.name, logicalName, name);
    assert.deepEqual(after.get(name), expected, name);
  }
});

test('SQL Server commit times are converted from the time zone of the server', async (t) => {
  const server = ordersServer(t);
  server.serverUtcOffsetMinutes = 120;
  server.commit(5, []);
  const run = await start(t, { snapshotMode: 'no_data' });
  await delay(20);
  const before = Date.now();
  server.commit(6, [{ table: 'orders', insert: row(1) }], { time: '2026-01-02T12:00:00.000Z' });
  const [created] = await run.until((records) => records.length === 1);
  assert.equal(created.value.get('source').get('ts_ms'), BigInt(Date.parse('2026-01-02T10:00:00.000Z')));
  assert.ok(created.value.get('ts_ms') >= BigInt(before), 'the envelope has the processing time');
});

test('SQL Server table lists accept schema.table names as the Java connector does', async (t) => {
  const server = ordersServer(t, [row(1)]);
  server.createTable('customers', orderColumns, [row(7)]);
  server.enableCdc('customers', 1);
  server.commit(5, []);
  const included = await start(t, { tableIncludeList: ['dbo\\.orders'] });
  assert.deepEqual(summaries(await included.until((records) => records.length === 1)), ['r:1']);
  await included.stop();
  const excluded = await start(t, { tableExcludeList: ['dbo\\.orders'] });
  assert.deepEqual(summaries(await excluded.until((records) => records.length === 1)), ['r:7']);
  await excluded.stop();
  const qualified = await start(t, { tableIncludeList: ['inventory\\.dbo\\.orders'] });
  assert.deepEqual(summaries(await qualified.until((records) => records.length === 1)), ['r:1']);
});

for (const dataQueryMode of ['direct', 'function']) {
  test(`SQL Server ${dataQueryMode} mode switches capture instances without a gap or repetition`, async (t) => {
    const server = ordersServer(t, [row(1)]);
    server.commit(5, []);
    const run = await start(t, { includeSchemaChanges: true, dataQueryMode });
    await run.until((records) => summaries(records).length === 1);
    server.addColumn('orders', { name: 'note', type: 'nvarchar', maxLength: 20, nullable: true });
    server.commit(6, [{ table: 'orders', insert: { ...row(2), note: 'old' } }]);
    server.enableCdc('orders', 7, { instance: 'dbo_orders_v2', createDate: '2026-01-02T00:00:00.000Z' });
    server.commit(7, [{ table: 'orders', insert: { ...row(3), note: 'new' } }]);
    server.commit(8, [{ table: 'orders', update: [{ ...row(3), note: 'new' }, { ...row(3), note: 'newer' }] }]);
    await run.until((records) => summaries(records).length === 4);
    server.disableCdc('dbo_orders');
    server.commit(9, [{ table: 'orders', insert: { ...row(4), note: 'newest' } }]);
    await run.until((records) => summaries(records).length === 5);
    await delay(300);

    assert.deepEqual(summaries(run.records), ['r:1', 'c:2', 'c:3', 'u:3', 'c:4']);
    const rows = dataRecords(run.records).map((record) => plain(record.value.get('after')));
    assert.deepEqual(rows.map((value) => value.note), [undefined, undefined, 'new', 'newer', 'newest']);
    const changes = run.records.filter((record) => record.valueSchema.name.endsWith('SchemaChangeValue'));
    assert.deepEqual(changes.map((record) => record.value.get('tableChanges')[0].get('type')), ['CREATE', 'ALTER']);
    assert.equal(run.records.indexOf(changes[1]), run.records.indexOf(dataRecords(run.records)[2]) - 1);
  });
}

test('SQL Server restarts between two capture instances and reads each for its own range', async (t) => {
  const server = ordersServer(t);
  server.commit(5, [{ table: 'orders', insert: row(1) }]);
  const offsets = { value: null };
  const schemaHistoryStore = new MemorySchemaHistoryStore();
  const first = await start(t, { schemaHistoryStore }, offsets);
  server.commit(6, [{ table: 'orders', insert: row(2) }]);
  await first.until((records) => summaries(records).includes('c:2'));
  await first.stop();

  server.commit(7, [{ table: 'orders', insert: row(3) }]);
  server.dropColumn('orders', 'name');
  server.addColumn('orders', { name: 'note', type: 'nvarchar', maxLength: 20, nullable: true });
  server.enableCdc('orders', 8, { instance: 'dbo_orders_v2', createDate: '2026-01-02T00:00:00.000Z' });
  server.commit(9, [{ table: 'orders', insert: { id: 4, note: 'new' } }]);
  const second = await start(t, { schemaHistoryStore, includeSchemaChanges: true }, offsets);
  await second.until((records) => summaries(records).length === 2);
  assert.deepEqual(dataRecords(second.records).map((record) => plain(record.value.get('after'))),
    [{ id: 3, name: 'order 3' }, { id: 4, note: 'new' }]);
  assert.equal(second.records.filter((record) => record.value?.schema.name?.endsWith('SchemaChangeValue')).length > 0, true);
});

test('SQL Server snapshots a table whose capture instance still has a dropped column', async (t) => {
  const server = ordersServer(t, [row(1)]);
  server.dropColumn('orders', 'name');
  server.commit(5, []);
  const run = await start(t);
  const [read] = await run.until((records) => records.length === 1);
  assert.deepEqual(plain(read.value.get('after')), { id: 1, name: null });
});

test('SQL Server captures tables that are enabled for CDC while the connector runs or is stopped', async (t) => {
  const server = ordersServer(t);
  server.commit(5, []);
  const offsets = { value: null };
  const first = await start(t, { snapshotMode: 'no_data' }, offsets);
  await delay(20);
  server.commit(6, [{ table: 'orders', insert: row(1) }]);
  await first.until((records) => records.length === 1);
  server.createTable('customers', orderColumns);
  server.enableCdc('customers', 7, { createDate: '2026-01-03T00:00:00.000Z' });
  server.commit(8, [{ table: 'customers', insert: row(2) }]);
  await first.until((records) => records.length === 2);
  assert.equal(first.records[1].topic, 'server1.inventory.dbo.customers');
  await first.stop();

  server.createTable('items', orderColumns);
  server.enableCdc('items', 9, { createDate: '2026-01-03T00:00:00.000Z' });
  server.commit(10, [{ table: 'items', insert: row(3) }]);
  const second = await start(t, { snapshotMode: 'when_needed' }, offsets);
  await second.until((records) => records.length === 1);
  assert.deepEqual(summaries(second.records), ['c:3']);
});

test('SQL Server cleanup of an idle period does not stop a running connector, and lost changes are still reported', async (t) => {
  const server = ordersServer(t);
  server.commit(5, [{ table: 'orders', insert: row(1) }]);
  const offsets = { value: null };
  const run = await start(t, { snapshotMode: 'no_data' }, offsets);
  await delay(20);
  server.commit(6, [{ table: 'orders', insert: row(2) }]);
  await run.until((records) => records.length === 1);
  const saved = offsets.value;
  server.commit(20, [], { empty: true });
  await delay(600);
  server.cleanup(20);
  await delay(300);
  server.commit(21, [{ table: 'orders', insert: row(3) }]);
  await run.until((records) => records.length === 2);
  assert.deepEqual(summaries(run.records), ['c:2', 'c:3']);
  await run.stop();

  server.commit(30, []);
  server.cleanup(30);
  const lost = await start(t, { snapshotMode: 'no_data' }, { value: saved });
  await assert.rejects(lost.until((records) => records.length === 1), /CDC retention for dbo\.orders/);
});

test('SQL Server resumes inside the newest transaction without waiting for another one', async (t) => {
  const server = ordersServer(t);
  server.commit(5, []);
  const offsets = { value: null };
  const first = await start(t, { snapshotMode: 'no_data' }, offsets);
  await delay(20);
  first.commitLimit = 2;
  server.commit(6, [1, 2, 3, 4].map((id) => ({ table: 'orders', insert: row(id) })));
  await first.until((records) => records.length === 2);
  await first.stop();
  const second = await start(t, { snapshotMode: 'no_data' }, offsets);
  await second.until((records) => records.length === 2);
  assert.deepEqual(summaries([...first.records, ...second.records]), ['c:1', 'c:2', 'c:3', 'c:4']);
});

test('SQL Server pairs updates that a page or a buffer boundary splits', async (t) => {
  const server = ordersServer(t);
  server.commit(5, []);
  const run = await start(t, { snapshotMode: 'no_data', streamingFetchSize: 1, maxTransactionEvents: 1 });
  await delay(20);
  server.commit(6, [
    { table: 'orders', insert: row(1) },
    { table: 'orders', update: [row(1), row(1, 'changed')] },
    { table: 'orders', update: [row(1, 'changed'), row(1, 'again')] },
    { table: 'orders', delete: row(1, 'again') },
  ]);
  await run.until((records) => records.length === 5);
  assert.deepEqual(summaries(run.records), ['c:1', 'u:1', 'u:1', 'd:1', 'tombstone']);
  assert.deepEqual(run.records.slice(1, 3).map((record) => record.value.get('before').get('name')), ['order 1', 'changed']);
  assert.deepEqual(run.records.slice(0, 4).map((record) => record.value.get('source').get('event_serial_no')), [1n, 2n, 2n, 1n]);
});

test('SQL Server key updates are a delete, a tombstone and a create that link to each other', async (t) => {
  const server = ordersServer(t);
  server.commit(5, []);
  const offsets = { value: null };
  const first = await start(t, { snapshotMode: 'no_data' }, offsets);
  await delay(20);
  first.commitLimit = 1;
  server.commit(6, [{ table: 'orders', update: [row(1), row(2, 'order 1')] }]);
  await first.until((records) => records.length === 1);
  await first.stop();
  assert.deepEqual(summaries(first.records), ['d:1']);
  const second = await start(t, { snapshotMode: 'no_data' }, offsets);
  await second.until((records) => records.length === 3);
  assert.deepEqual(summaries(second.records), ['d:1', 'tombstone', 'c:2']);
  const [deleted, , created] = second.records;
  assert.equal(deleted.key.get('id'), 1);
  assert.equal(deleted.headers[0].key, '__debezium.newkey');
  assert.equal(deleted.headers[0].value.get('id'), 2);
  assert.equal(created.key.get('id'), 2);
  assert.equal(created.headers[0].key, '__debezium.oldkey');
  assert.equal(created.headers[0].value.get('id'), 1);
});

test('SQL Server transaction metadata counts events per table identifier', async (t) => {
  const server = ordersServer(t);
  server.commit(5, []);
  const run = await start(t, { snapshotMode: 'no_data', provideTransactionMetadata: true });
  await delay(20);
  server.commit(6, [{ table: 'orders', insert: row(1) }, { table: 'orders', insert: row(2) }]);
  await run.until((records) => records.length === 4);
  const end = run.records[3].value;
  assert.equal(end.get('status'), 'END');
  assert.equal(end.get('data_collections')[0].get('data_collection'), 'inventory.dbo.orders');
});

test('SQL Server snapshots page varchar keys in the order of their SQL collation', async (t) => {
  const keys = ['a-c', 'ab', 'abd', 'a-d', 'b-a', 'ba'];
  const server = ordersServer(t, keys.map((id) => ({ id })), [
    { name: 'id', type: 'varchar', maxLength: 20, collation: 'SQL_Latin1_General_CP1_CI_AS', key: 1 }]);
  server.createTable('signals', signalColumns);
  server.enableCdc('signals', 1);
  server.commit(5, []);
  const run = await start(t, { snapshotFetchSize: 1, incrementalSnapshotChunkSize: 1, signalDataCollectionList: ['inventory.dbo.signals'] });
  await run.until((records) => records.length === keys.length);
  assert.deepEqual(summaries(run.records).sort(), keys.map((key) => `r:${key}`).sort());
  await run.task.handleSignal({ id: 's1', type: 'execute-snapshot', data: '{"type":"INCREMENTAL","data-collections":["inventory.dbo.orders"]}' });
  const incremental = (records) => records.filter((record) => record.value?.get('source')?.get('snapshot') === 'incremental');
  await run.until((records) => incremental(records).length === keys.length);
  assert.deepEqual(summaries(incremental(run.records)).sort(), keys.map((key) => `r:${key}`).sort());
});

for (const [name, options] of [['without a primary key', { keyless: true }], ['with an uncaptured part of the primary key', { columns: ['id', 'name'] }]]) {
  test(`SQL Server snapshots a table ${name} with one statement`, async (t) => {
    const server = new FakeSqlServer().install(t);
    const columns = options.keyless === true
      ? [{ ...orderColumns[0], key: undefined }, orderColumns[1]]
      : [...orderColumns, { name: 'line', type: 'int', key: 2 }];
    server.createTable('orders', columns, [1, 1, 1, 2, 2, 3, 3].map((id, line) => (
      { ...row(id), ...(options.keyless === true ? {} : { line }) })));
    server.enableCdc('orders', 1, options);
    server.commit(5, []);
    const run = await start(t, { snapshotFetchSize: 2 });
    await run.until((records) => records.length === 7);
    assert.deepEqual(summaries(run.records), ['r:1', 'r:1', 'r:1', 'r:2', 'r:2', 'r:3', 'r:3']);
    const reads = server.statements.filter((statement) => /AS source_row/.test(statement));
    assert.equal(reads.length, 1, 'pages without a unique order may overlap or skip rows');
  });
}

test('SQL Server connector stops in the middle of a snapshot and releases its connection', { timeout: 10_000 }, async (t) => {
  const server = ordersServer(t, Array.from({ length: 50 }, (_, index) => row(index)), [{ ...orderColumns[0], key: undefined }, orderColumns[1]]);
  server.commit(5, []);
  const run = await start(t, { snapshotFetchSize: 2 });
  run.commitLimit = 5;
  await run.until((records) => records.length === 5);
  await run.stop();
  assert.deepEqual(run.errors, []);
  assert.ok([...server.pools].every((pool) => !pool.connected && pool.openTransactions.size === 0));
});

test('SQL Server connector reports a failure after the snapshot transaction began instead of hanging', { timeout: 10_000 }, async (t) => {
  const server = ordersServer(t);
  server.failures.push({ matches: /AS max_start_lsn/, times: 1, error: () => requestError('permission denied', 229) });
  await assert.rejects(start(t), /permission denied/);
});

test('SQL Server streaming survives transient errors without a gap or repetition', async (t) => {
  const warnings = [];
  const onWarning = (warning) => warnings.push(warning.message);
  process.on('warning', onWarning);
  t.after(() => process.off('warning', onWarning));
  const server = ordersServer(t);
  server.createTable('customers', orderColumns);
  server.enableCdc('customers', 1);
  server.commit(5, []);
  const run = await start(t, { snapshotMode: 'no_data', streamingFetchSize: 1 });
  await delay(20);
  const failures = [
    requestError('Failed to connect', undefined, 'ESOCKET'),
    requestError('Timeout: Request failed to complete', undefined, 'ETIMEOUT'),
    requestError('Transaction was deadlocked on lock resources with another process', 1205),
    requestError('Could not continue scan with NOLOCK due to data movement.', 601),
  ];
  for (const [index, error] of failures.entries()) {
    server.failures.push({ matches: /dbo_customers_CT/, times: 1, error: () => error });
    server.commit(6 + index, [
      { table: 'orders', insert: row(index * 2) }, { table: 'customers', insert: row(index * 2 + 1) }]);
    await run.until((records) => records.length === (index + 1) * 2);
  }
  assert.deepEqual(summaries(run.records), [0, 1, 2, 3, 4, 5, 6, 7].map((id) => `c:${id}`));
  assert.ok(warnings.some((message) => /transient error \(Failed to connect\)/.test(message)));

  server.failures.push({ matches: /dbo_orders_CT/, times: 1, error: () => requestError('The SELECT permission was denied', 229) });
  server.commit(30, [{ table: 'orders', insert: row(9) }]);
  await assert.rejects(run.until((records) => records.length === 9), /permission was denied/);
});

test('SQL Server stops retrying after the configured number of retries', async (t) => {
  const server = ordersServer(t);
  server.commit(5, []);
  server.failures.push({ matches: /^SELECT sys\.fn_cdc_get_max_lsn\(\) AS max_lsn$/, times: Infinity, error: () => requestError('reset', undefined, 'ECONNRESET') });
  const run = await start(t, { snapshotMode: 'no_data', reconnect: { initialDelayMs: 0, maxDelayMs: 0, maxRetries: 2 } });
  await assert.rejects(run.until((records) => records.length === 1), /reset/);
  assert.equal(server.statements.filter((statement) => /AS max_lsn$/.test(statement)).length, 3);
});

test('SQL Server idle connection errors do not crash the process, and slow statements get ten minutes', async (t) => {
  const server = ordersServer(t);
  server.commit(5, []);
  const run = await start(t, { snapshotMode: 'no_data' });
  const [pool] = server.pools;
  pool.emit('error', new Error('idle connection closed'));
  assert.equal(pool.config.requestTimeout, 600_000);
  server.commit(6, [{ table: 'orders', insert: row(1) }]);
  await run.until((records) => records.length === 1);
});

const signalOptions = { signalDataCollectionList: ['inventory.dbo.signals'], tableIncludeList: ['inventory\\.dbo\\..*'], incrementalSnapshotChunkSize: 2 };
const executeSnapshot = (id, collection, extra = {}) => ({
  table: 'signals',
  insert: { id, type: 'execute-snapshot', data: JSON.stringify({ type: 'INCREMENTAL', 'data-collections': [collection], ...extra }) },
});
const incrementalReads = (records) => records.filter((record) => record.value !== null &&
  record.value.get('op') === 'r' && record.value.get('source').get('snapshot') === 'incremental');

async function incrementalServer(t, options = {}) {
  const server = ordersServer(t, [1, 2, 3, 4, 5].map((id) => row(id)));
  server.createTable('signals', signalColumns);
  server.enableCdc('signals', 1);
  server.commit(5, []);
  const offsets = { value: null };
  const run = await start(t, { snapshotMode: 'no_data', ...signalOptions, ...options }, offsets);
  await delay(20);
  return { server, run, offsets };
}

test('SQL Server signals that cannot be executed are ignored', async (t) => {
  const { server, run } = await incrementalServer(t);
  server.commit(6, [executeSnapshot('typo', 'inventory\\.dbo\\.orderz')]);
  server.commit(7, [executeSnapshot('bad-condition', 'inventory\\.dbo\\.orders', {
    'additional-conditions': [{ 'data-collection': 'inventory\\.dbo\\.orders', filter: 'missing_column = 1' }] })]);
  await delay(100);
  server.commit(1_000, [executeSnapshot('good', 'inventory.dbo.orders'), {
    table: 'signals', insert: { id: 'bad-stop', type: 'stop-snapshot', data: '{"type":"INCREMENTAL","data-collections":["dbo.[orders"]}' } }]);
  await run.until((records) => incrementalReads(records).length === 5);
  assert.deepEqual(summaries(incrementalReads(run.records)), ['r:1', 'r:2', 'r:3', 'r:4', 'r:5']);
});

test('SQL Server incremental snapshots repeat the chunk that a transient error interrupted', async (t) => {
  const { server, run } = await incrementalServer(t);
  let signalInserts = 0;
  server.failures.push({
    matches: { test: (statement) => /^INSERT INTO/.test(statement) && ++signalInserts === 4 },
    times: 1,
    error: () => requestError('socket hang up', undefined, 'ECONNRESET'),
  });
  server.commit(6, [executeSnapshot('s1', 'inventory.dbo.orders')]);
  await run.until((records) => incrementalReads(records).length === 5);
  assert.ok(signalInserts > 4);
  assert.deepEqual(summaries(incrementalReads(run.records)), ['r:1', 'r:2', 'r:3', 'r:4', 'r:5']);
});

test('SQL Server does not repeat the initial snapshot after a restart inside an incremental snapshot', async (t) => {
  const { server, run, offsets } = await incrementalServer(t);
  run.commitLimit = 4;
  server.commit(6, [executeSnapshot('s1', 'inventory.dbo.orders')]);
  await run.until((records) => records.length === 4);
  await run.stop();
  assert.equal(offsets.value.snapshot, 'incremental');
  const second = await start(t, { snapshotMode: 'initial', ...signalOptions }, offsets);
  await second.until((records) => incrementalReads(records).some((record) => record.value.get('after').get('id') === 5));
  assert.ok(second.records.every((record) => record.value.get('source').get('snapshot') !== 'true'));
  const ids = new Set(incrementalReads([...run.records, ...second.records]).map((record) => record.value.get('after').get('id')));
  assert.deepEqual([...ids].sort(), [1, 2, 3, 4, 5]);
});

test('SQL Server incremental snapshots read the table of a case-sensitive name', async (t) => {
  const server = ordersServer(t, [row(1), row(2)]);
  server.createTable('ORDERS_', orderColumns, [row(7)]);
  server.sqlite.exec("UPDATE sys.tables SET name = 'Orders' WHERE name = 'ORDERS_'");
  server.enableCdc('ORDERS_', 1);
  server.createTable('signals', signalColumns);
  server.enableCdc('signals', 1);
  server.commit(5, []);
  const seen = [];
  const original = server.translate.bind(server);
  server.translate = (statement, inputs) => {
    seen.push(...(/\[Orders\] AS source_row|\[orders\] AS source_row/.exec(statement) ?? []));
    return original(statement.replaceAll('[Orders]', '[ORDERS_]'), inputs);
  };
  const run = await start(t, { snapshotMode: 'no_data', ...signalOptions });
  await delay(20);
  await run.task.handleSignal({ id: 's1', type: 'execute-snapshot', data: '{"type":"INCREMENTAL","data-collections":["inventory.dbo.orders"]}' });
  await run.until((records) => incrementalReads(records).length === 3);
  assert.deepEqual(new Map(incrementalReads(run.records).map((record) => [record.value.get('after').get('id'), record.topic])), new Map([
    [7, 'server1.inventory.dbo.Orders'], [1, 'server1.inventory.dbo.orders'], [2, 'server1.inventory.dbo.orders']]));
});

for (const snapshotIsolationMode of ['read_uncommitted', 'exclusive', 'snapshot']) {
  test(`SQL Server streams with committed reads after a snapshot with isolation mode ${snapshotIsolationMode}`, async (t) => {
    const server = ordersServer(t, [row(1)]);
    server.commit(5, []);
    const levels = { snapshot: new Set(), streaming: new Set() };
    const original = server.run.bind(server);
    server.run = (statement, inputs) => {
      const [pool] = server.pools;
      if (/ AS source_row/.test(statement)) levels.snapshot.add(pool.isolationLevel);
      if (/_CT\]/.test(statement)) levels.streaming.add(pool.isolationLevel);
      return original(statement, inputs);
    };
    const run = await start(t, { snapshotIsolationMode });
    await run.until((records) => records.length === 1);
    server.commit(6, [{ table: 'orders', insert: row(2) }]);
    await run.until((records) => records.length === 2);
    assert.notDeepEqual([...levels.snapshot], [mssql.ISOLATION_LEVEL.READ_COMMITTED]);
    assert.deepEqual([...levels.streaming], [mssql.ISOLATION_LEVEL.READ_COMMITTED]);
  });
}

test('SQL Server mode when_needed_no_data continues without a snapshot when the saved position is gone', async (t) => {
  const server = ordersServer(t, [row(1), row(2)]);
  server.commit(5, []);
  const offsets = { value: null };
  const first = await start(t, { snapshotMode: 'when_needed_no_data' }, offsets);
  await delay(20);
  server.commit(6, [{ table: 'orders', insert: row(3) }]);
  await first.until((records) => records.length === 1);
  await first.stop();
  server.commit(20, [{ table: 'orders', insert: row(4) }]);
  server.commit(30, []);
  server.cleanup(25);
  const second = await start(t, { snapshotMode: 'when_needed_no_data' }, offsets);
  await delay(20);
  server.commit(31, [{ table: 'orders', insert: row(5) }]);
  await second.until((records) => records.length === 1);
  assert.deepEqual(summaries(second.records), ['c:5']);
});

for (const [name, change] of [
  ['a dropped column', (server) => server.dropColumn('orders', 'name')],
  ['a new capture instance', (server) => {
    server.addColumn('orders', { name: 'extra', type: 'int', nullable: true });
    server.sqlite.exec('UPDATE dbo.orders SET extra = 7');
    const { number } = server.sqlite.prepare('SELECT MAX(start_lsn) AS number FROM cdc.lsn_time_mapping').get();
    server.enableCdc('orders', Buffer.from(number).readUInt32BE(4) + 1, { instance: 'dbo_orders_v2', createDate: '2026-01-05T00:00:00.000Z' });
  }],
]) {
  test(`SQL Server incremental snapshots continue after ${name}`, async (t) => {
    const server = ordersServer(t, [1, 2, 3, 4, 5, 6].map((id) => row(id)));
    server.createTable('signals', signalColumns);
    server.enableCdc('signals', 1);
    server.commit(5, []);
    const run = await start(t, { snapshotMode: 'no_data', ...signalOptions, incrementalSnapshotChunkSize: 1 });
    await delay(20);
    await run.task.handleSignal({ id: 's1', type: 'execute-snapshot', data: '{"type":"INCREMENTAL","data-collections":["inventory.dbo.orders"]}' });
    await run.until((records) => incrementalReads(records).length === 1);
    change(server);
    await run.until((records) => incrementalReads(records).length === 6);
    const rows = incrementalReads(run.records).map((record) => plain(record.value.get('after')));
    assert.deepEqual(rows.map(({ id }) => id), [1, 2, 3, 4, 5, 6]);
    assert.deepEqual(rows.at(-1), name === 'a dropped column' ? { id: 6, name: null } : { id: 6, name: 'order 6', extra: 7 });
  });
}

test('SQL Server stops when an incremental snapshot fails after its first rows', async (t) => {
  const { server, run } = await incrementalServer(t);
  let pages = 0;
  server.failures.push({ matches: { test: (statement) => /TOP \(@fetch_size\).*\[orders\]/.test(statement) && ++pages === 2 }, times: 1, error: () => requestError('The SELECT permission was denied', 229) });
  server.commit(6, [executeSnapshot('good', 'inventory.dbo.orders')]);
  await assert.rejects(run.until((records) => incrementalReads(records).length === 5), /permission was denied/);
  assert.ok(incrementalReads(run.records).length < 5);
});

function snapshotWarnings(t) {
  const warnings = [];
  const listener = ({ code, message }) => { if (/^DEBEZIUM_S(?:IGNAL|NAPSHOT)_/.test(code)) warnings.push(message); };
  process.on('warning', listener);
  t.after(() => process.off('warning', listener));
  return warnings;
}

const isOrdersPage = (statement) => /TOP \(@fetch_size\).*\[orders\]/.test(statement);
/** Runs an action while the given page of orders is read, so between the watermarks of a chunk. */
const duringPage = (server, page, action) => {
  let pages = 0;
  server.failures.push({ matches: { test: (statement) => { if (isOrdersPage(statement) && ++pages === page) action(); return false; } }, times: 1 });
};
const stopSnapshot = (id) => ({ table: 'signals', insert: { id, type: 'stop-snapshot', data: '{}' } });

test('SQL Server skips a table that fails at its first page or first row, and reports unreadable signals', async (t) => {
  const warnings = snapshotWarnings(t);
  const customConverters = [{
    configure() {},
    converterFor(field, registration) {
      if (field.name() !== 'name') return;
      registration.register(Schema.primitive('string', { optional: true }), (value) => {
        if (value === 'order 1') throw new Error('cannot convert');
        return value;
      });
    },
  }];
  for (const [options, expected] of [[{}, /Divide by zero/], [{ customConverters }, /Could not convert|cannot convert/]]) {
    const { server, run } = await incrementalServer(t, options);
    if (options.customConverters === undefined) {
      server.failures.push({ matches: { test: isOrdersPage }, times: 1, error: () => requestError('Divide by zero error encountered.', 8134) });
      server.commit(6, [{ table: 'signals', insert: { id: 'text', type: 'execute-snapshot', data: 'no JSON' } }]);
    }
    server.commit(7, [executeSnapshot('bad', 'inventory.dbo.orders')]);
    const count = warnings.length + (options.customConverters === undefined ? 2 : 1);
    await run.until(() => warnings.length === count, 'the warnings');
    assert.match(warnings.at(-1), expected);
    assert.deepEqual(run.errors, []);
  }
});

test('SQL Server stop signals inside a window only stop earlier requests', async (t) => {
  const last = await incrementalServer(t, { incrementalSnapshotChunkSize: 10 });
  duringPage(last.server, 1, () => last.server.commit(13, [stopSnapshot('stop')]));
  last.server.commit(6, [executeSnapshot('one', 'inventory.dbo.orders')]);
  await last.run.until((records) => incrementalReads(records).length === 5);
  await delay(100);
  last.server.commit(5000, [executeSnapshot('two', 'inventory.dbo.orders')]);
  await last.run.until((records) => incrementalReads(records).length === 10, 'the snapshot after the stop');

  const { server, run } = await incrementalServer(t);
  duringPage(server, 1, () => server.commit(13, [stopSnapshot('stop'), executeSnapshot('two', 'inventory.dbo.orders')]));
  server.commit(6, [executeSnapshot('one', 'inventory.dbo.orders')]);
  await run.until((records) => incrementalReads(records).length === 7, 'the request in the transaction of the stop');
});

test('SQL Server keeps the snapshot position in offsets saved after a restart', async (t) => {
  const { server, run, offsets } = await incrementalServer(t);
  run.commitLimit = 4;
  server.commit(6, [executeSnapshot('one', 'inventory.dbo.orders')]);
  await run.until((records) => records.length === 4);
  await run.stop();
  const key = offsets.value.incremental_snapshot_primary_key;
  assert.equal(key, '[2]');
  server.failures.push({ matches: { test: isOrdersPage }, times: Infinity, error: () => requestError('socket hang up', undefined, 'ECONNRESET') });
  const second = await start(t, { snapshotMode: 'no_data', ...signalOptions }, offsets);
  server.commit(900, [{ table: 'orders', insert: row(50) }]);
  await second.until((records) => records.some((record) => record.topic.endsWith('.orders')));
  assert.equal(offsets.value.incremental_snapshot_primary_key, key);
});
