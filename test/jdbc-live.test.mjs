import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import test, { after, before, describe } from 'node:test';
import mysql from 'mysql2/promise';
import pg from 'pg';
import {
  Circle, Envelope, Geometry, JdbcSinkConnector, Line, Point, Schema, SinkRecord, Struct,
} from '../dist/index.js';

const postgresHost = process.env.DEBEZIUM_TEST_POSTGRES_HOST;
const mysqlHost = process.env.DEBEZIUM_TEST_MYSQL_HOST;
const scope = `dbz_jdbc_${randomBytes(5).toString('hex')}`;

const logical = (type, name, parameters) => Schema.primitive(type, {
  optional: true, ...(name === undefined ? {} : { name, version: 1 }), ...(parameters === undefined ? {} : { parameters }),
});
const text = Schema.primitive('string', { optional: true });
const variableDecimal = Schema.struct([
  { name: 'scale', schema: Schema.INT32_SCHEMA }, { name: 'value', schema: Schema.BYTES_SCHEMA },
], { name: 'io.debezium.data.VariableScaleDecimal', version: 1, optional: true });
const variable = (scale, bytes) => new Struct(variableDecimal).put('scale', scale).put('value', Buffer.from(bytes));

function unscaled(value) {
  let hex = BigInt.asUintN(128, value).toString(16).padStart(32, '0');
  if (value >= 0n) hex = hex.replace(/^(?:00)+(?=[0-7])/, '');
  return Buffer.from(hex, 'hex');
}

let offset = 0n;
function sinkRecord(topic, fields, options = {}) {
  const schemas = Object.entries(fields).map(([name, [schema]]) => ({ name, schema }));
  const valueSchema = Schema.struct(schemas);
  const value = new Struct(valueSchema);
  for (const [name, [, content]] of Object.entries(fields)) value.put(name, content);
  return keyed(topic, valueSchema, value, options);
}

function keyed(topic, valueSchema, value, { key, keySchema } = {}) {
  return new SinkRecord({
    topic, kafkaPartition: 0, kafkaOffset: offset++, valueSchema, value,
    ...(key === undefined ? {} : { key, keySchema }),
  });
}

function idKey(id, name = 'id', type = Schema.INT32_SCHEMA) {
  const keySchema = Schema.struct([{ name, schema: type }]);
  return { keySchema, key: new Struct(keySchema).put(name, id) };
}

async function startTask(config) {
  const connector = new JdbcSinkConnector();
  assert.deepEqual(connector.validate(config), []);
  connector.start(config, { requestTaskReconfiguration() {}, raiseError() {} });
  const task = connector.taskFactory().create();
  await task.start(config, {});
  return task;
}

async function write(config, ...batches) {
  const task = await startTask(config);
  try {
    for (const batch of batches) {
      await task.put(batch);
      await task.flush([]);
    }
  } finally {
    await task.stop();
  }
}

const upsert = {
  'insert.mode': 'upsert', 'primary.key.mode': 'record_key', 'delete.enabled': 'true', 'flush.retry.delay.ms': '20',
};

describe('JDBC sink on PostgreSQL', { skip: !postgresHost }, () => {
  const connection = {
    host: postgresHost,
    port: Number(process.env.DEBEZIUM_TEST_POSTGRES_PORT ?? 5432),
    database: process.env.DEBEZIUM_TEST_POSTGRES_DATABASE ?? 'postgres',
    user: process.env.DEBEZIUM_TEST_POSTGRES_USER ?? 'postgres',
    password: process.env.DEBEZIUM_TEST_POSTGRES_PASSWORD ?? '',
    options: `-csearch_path=${scope}`,
  };
  const target = {
    'connection.url': `jdbc:postgresql://${connection.host}:${connection.port}/${connection.database}` +
      `?options=${encodeURIComponent(connection.options)}&application_name=${scope}`,
    'connection.username': connection.user,
    'connection.password': connection.password,
  };
  let admin;
  const rows = async (sql) => (await admin.query({ text: sql, rowMode: 'array', types: { getTypeParser: () => String } })).rows;

  before(async () => {
    admin = new pg.Client(connection);
    await admin.connect();
    await admin.query(`CREATE SCHEMA ${scope}; SET TIME ZONE 'UTC'; SET intervalstyle = 'postgres'`);
  });
  after(async () => {
    await admin.query(`DROP SCHEMA ${scope} CASCADE`);
    await admin.end();
  });

  const point = Point.createValue(Point.schema(true), 1.5, -2);
  const cases = [
    ['date', logical('int32', 'io.debezium.time.Date'), 20_001, '2024-10-05'],
    ['date', logical('int32', 'org.apache.kafka.connect.data.Date'), -719_528, '0001-01-01 BC'],
    ['date', logical('int32', 'io.debezium.time.Date'), 2_146_033_979, 'infinity'],
    ['time(3)', logical('int32', 'io.debezium.time.Time'), 3_723_004, '01:02:03.004'],
    ['time(6)', logical('int64', 'io.debezium.time.MicroTime'), 86_399_999_999n, '23:59:59.999999'],
    ['time(6)', logical('int64', 'io.debezium.time.NanoTime'), 1_000n, '00:00:00.000001'],
    ['timestamp(3)', logical('int64', 'io.debezium.time.Timestamp'), 1_700_000_000_123n, '2023-11-14 22:13:20.123'],
    ['timestamp(3)', logical('int64', 'org.apache.kafka.connect.data.Timestamp'), -1n, '1969-12-31 23:59:59.999'],
    ['timestamp(6)', logical('int64', 'io.debezium.time.MicroTimestamp'), 1_700_000_000_123_456n, '2023-11-14 22:13:20.123456'],
    ['timestamp(6)', logical('int64', 'io.debezium.time.MicroTimestamp'), 9_223_372_036_825_200_000n, 'infinity'],
    ['timestamp(6)', logical('int64', 'io.debezium.time.NanoTimestamp'), 1_700_000_000_123_456_000n, '2023-11-14 22:13:20.123456'],
    ['timestamptz(3)', logical('int64', 'io.debezium.time.Timestamp'), 0n, '1970-01-01 00:00:00+00'],
    ['timestamptz(6)', logical('string', 'io.debezium.time.ZonedTimestamp'), '2024-07-01T12:00:00.000001+02:00', '2024-07-01 10:00:00.000001+00'],
    ['timestamp(6)', logical('string', 'io.debezium.time.ZonedTimestamp'), '2024-07-01T12:00:00.000001+02:00', '2024-07-01 10:00:00.000001'],
    ['timestamptz', logical('string', 'io.debezium.time.ZonedTimestamp'), '-infinity', '-infinity'],
    ['timetz(6)', logical('string', 'io.debezium.time.ZonedTime'), '10:11:12.5Z', '10:11:12.5+00'],
    ['time(6)', logical('string', 'io.debezium.time.ZonedTime'), '01:30:00+02:00', '23:30:00'],
    ['interval', logical('int64', 'io.debezium.time.MicroDuration'), -5_000_001n, '-00:00:05.000001'],
    ['interval', logical('string', 'io.debezium.time.Interval'), 'P1Y2M3DT4H5M6.789S', '1 year 2 mons 3 days 04:05:06.789'],
    ['bigint', logical('int64', 'io.debezium.time.MicroTimestamp'), 1_700_000_000_123_456n, '1700000000123456'],
    ['text', logical('int32', 'io.debezium.time.Date'), 0, '1970-01-01'],
    ['numeric(10,2)', logical('bytes', 'org.apache.kafka.connect.data.Decimal', { scale: '2' }), new Uint8Array([4, 210]), '12.34'],
    ['numeric(38,5)', logical('bytes', 'org.apache.kafka.connect.data.Decimal', { scale: '5' }), unscaled(-12_345_678_901_234_567_890_123_456_789n), '-123456789012345678901234.56789'],
    ['integer', logical('bytes', 'org.apache.kafka.connect.data.Decimal', { scale: '2' }), unscaled(700n), '7'],
    ['numeric', variableDecimal, variable(4, [0xff]), '-0.0001'],
    ['numeric', variableDecimal, variable(-2, [3]), '300'],
    ['bytea', logical('bytes'), new Uint8Array([0, 255, 10]), '\\x00ff0a'],
    ['bit(10)', logical('bytes', 'io.debezium.data.Bits', { length: '10' }), new Uint8Array([0b101, 0b10]), '1000000101'],
    ['bit(4)', logical('bytes', 'io.debezium.data.Bits', { length: '4' }), new Uint8Array([]), '0000'],
    ['varbit(8)', logical('bytes', 'io.debezium.data.Bits', { length: '8' }), new Uint8Array([5]), '101'],
    ['bit(1)', logical('boolean'), true, '1'],
    ['smallint', logical('boolean'), true, '1'],
    ['jsonb', logical('string', 'io.debezium.data.Json'), '{"a": 9007199254740993}', '{"a": 9007199254740993}'],
    ['uuid', logical('string', 'io.debezium.data.Uuid'), 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'],
    ['bigint', logical('int64'), 9_223_372_036_854_775_807n, '9223372036854775807'],
    ['double precision', logical('float64'), Number.NaN, 'NaN'],
    ['double precision', logical('float64'), -0, '-0'],
    ['real', logical('float32'), Number.NEGATIVE_INFINITY, '-Infinity'],
    ['int[]', Schema.array(logical('int32'), { optional: true }), [1, null, 3], '{1,NULL,3}'],
    ['text[]', Schema.array(text, { optional: true }), ['a"b', 'NULL', '', 'c,d'], '{"a\\"b","NULL","","c,d"}'],
    ['date[]', Schema.array(logical('int32', 'io.debezium.time.Date'), { optional: true }), [0, 1], '{1970-01-01,1970-01-02}'],
    ['numeric(5,1)[]', Schema.array(logical('bytes', 'org.apache.kafka.connect.data.Decimal', { scale: '1' }), { optional: true }), [Buffer.from([15])], '{1.5}'],
    ['jsonb', Schema.array(logical('int32'), { optional: true }), [1, 2], '[1, 2]'],
    ['jsonb', Schema.map(Schema.STRING_SCHEMA, logical('int64'), { optional: true }), { big: 9_007_199_254_740_993n }, '{"big": 9007199254740993}'],
    ['point', Point.schema(true), point, '(1.5,-2)'],
    ['circle', Circle.schema(), Circle.createValue(Circle.schema(), 1, 2, 3), '<(1,2),3>'],
    ['line', Line.schema(), Line.createValue(Line.schema(), 1, 2, 3), '{1,2,3}'],
    ['timestamp', logical('int64', 'io.debezium.time.MicroTimestamp'), null, null],
  ];

  test('writes every logical type to the matching column type', async () => {
    const wrong = [];
    for (const [index, [type, schema, value, expected]] of cases.entries()) {
      const table = `types_${index}`;
      await admin.query(`CREATE TABLE ${table} (v ${type})`);
      const label = `${schema.name ?? schema.type} ${String(value)} -> ${type}`;
      try {
        await write(target, [sinkRecord(table, { v: [schema, value] })]);
        const stored = (await rows(`SELECT v::text FROM ${table}`))[0]?.[0];
        const actual = stored === undefined || value === null ? (await admin.query(`SELECT v FROM ${table}`)).rows[0]?.v : stored;
        if (actual !== expected) wrong.push(`${label}: ${actual}`);
      } catch (error) {
        wrong.push(`${label}: ${error.message}`);
      }
    }
    assert.deepEqual(wrong, []);
  });

  test('creates a usable column for every logical type', async () => {
    const wrong = [];
    for (const [index, [, schema, value]] of cases.entries()) {
      if (value === null) continue;
      try {
        await write({ ...target, 'schema.evolution': 'basic' }, [sinkRecord(`made_${index}`, { v: [schema, value] })]);
        assert.equal((await rows(`SELECT v IS NULL FROM made_${index}`))[0][0], 'f');
      } catch (error) {
        wrong.push(`${schema.name ?? schema.type} ${String(value)}: ${error.message}`);
      }
    }
    assert.deepEqual(wrong, []);
  });

  test('converts zoned timestamps to use.time.zone for columns without a zone', async () => {
    await admin.query('CREATE TABLE zones (at timestamp, z timestamptz)');
    const zoned = logical('string', 'io.debezium.time.ZonedTimestamp');
    await write({ ...target, 'use.time.zone': 'America/New_York' },
      [sinkRecord('zones', { at: [zoned, '2024-07-01T12:00:00.123456Z'], z: [zoned, '2024-07-01T12:00:00Z'] })]);
    assert.deepEqual(await rows('SELECT * FROM zones'), [['2024-07-01 08:00:00.123456', '2024-07-01 12:00:00+00']]);
  });

  test('matches unquoted mixed-case names and reserved words', async () => {
    await admin.query('CREATE TABLE Mixed_Names (Id int PRIMARY KEY, userName text, "order" int, "Exact" int, exact int)');
    const row = (id, name) => sinkRecord('Mixed.Names', {
      Id: [Schema.INT32_SCHEMA, id], userName: [text, name], order: [logical('int32'), 7], Exact: [logical('int32'), 8],
    }, idKey(id, 'Id'));
    await write({ ...target, ...upsert }, [row(1, 'a'), row(1, 'b')]);
    assert.deepEqual(await rows('SELECT id, username, "order", "Exact", exact IS NULL FROM mixed_names'), [['1', 'b', '7', '8', 't']]);
  });

  test('applies repeated keys, deletes and key-only rows in record order', async () => {
    await admin.query('CREATE TABLE ordered (id int PRIMARY KEY, v text)');
    const put = (id, value) => sinkRecord('ordered', { id: [Schema.INT32_SCHEMA, id], v: [text, value] }, idKey(id));
    const remove = (id) => keyed('ordered', null, null, idKey(id));
    await write({ ...target, ...upsert, 'batch.size': '2' },
      [put(1, 'a'), remove(1), put(1, 'b'), put(2, 'x'), put(2, 'y'), remove(3), put(4, 'z'), remove(4)]);
    assert.deepEqual(await rows('SELECT id, v FROM ordered ORDER BY id'), [['1', 'b'], ['2', 'y']]);
  });

  test('creates tables and adds columns with schema.evolution=basic', async () => {
    const config = { ...target, ...upsert, 'schema.evolution': 'basic' };
    const first = (id) => sinkRecord('srv.app.New', {
      id: [Schema.INT32_SCHEMA, id],
      Name: [text, 'n'],
      amount: [logical('bytes', 'org.apache.kafka.connect.data.Decimal', { scale: '2', 'connect.decimal.precision': '12' }), Buffer.from([4, 210])],
      at: [logical('int64', 'io.debezium.time.MicroTimestamp'), 1_700_000_000_123_456n],
      zoned: [logical('string', 'io.debezium.time.ZonedTimestamp'), '2024-01-01T00:00:00Z'],
      user: [Schema.array(logical('int32'), { optional: true }), [1]],
    }, idKey(id));
    const withDefault = Schema.primitive('string', { defaultValue: "it's" });
    const second = sinkRecord('srv.app.New', {
      id: [Schema.INT32_SCHEMA, 3], extra: [withDefault, 'given'], required: [Schema.INT32_SCHEMA, 5],
    }, idKey(3));
    await write(config, [keyed('srv.app.New', null, null, idKey(9)), first(1), first(2), second, first(4)]);
    assert.deepEqual(await rows('SELECT id, name, amount, at, zoned, "user", extra, required IS NULL FROM srv_app_new ORDER BY id'), [
      ['1', 'n', '12.34', '2023-11-14 22:13:20.123456', '2024-01-01 00:00:00+00', '{1}', "it's", 't'],
      ['2', 'n', '12.34', '2023-11-14 22:13:20.123456', '2024-01-01 00:00:00+00', '{1}', "it's", 't'],
      ['3', null, null, null, null, null, 'given', 'f'],
      ['4', 'n', '12.34', '2023-11-14 22:13:20.123456', '2024-01-01 00:00:00+00', '{1}', "it's", 't'],
    ]);
    assert.deepEqual(await rows(`SELECT a.attname, format_type(a.atttypid, a.atttypmod) FROM pg_attribute a
      WHERE attrelid = '${scope}.srv_app_new'::regclass AND attnum > 0 AND attname IN ('amount', 'at', 'zoned') ORDER BY 1`), [
      ['amount', 'numeric(12,2)'], ['at', 'timestamp(6) without time zone'], ['zoned', 'timestamp(6) with time zone'],
    ]);
  });

  test('rolls the whole flush back and refuses to report progress after a permanent error', async () => {
    await admin.query('CREATE TABLE atomic (id int PRIMARY KEY, v int NOT NULL)');
    const row = (id, value) => sinkRecord('atomic', { id: [Schema.INT32_SCHEMA, id], v: [logical('int32'), value] });
    const task = await startTask({ ...target, 'batch.size': '1' });
    try {
      await assert.rejects(async () => { await task.put([row(1, 1), row(2, null), row(3, 3)]); }, /not-null/);
      await assert.rejects(async () => { await task.preCommit([]); }, /not-null/);
    } finally {
      await task.stop();
    }
    assert.deepEqual(await rows('SELECT * FROM atomic'), []);
  });

  test('retries a deadlock without losing or repeating records', async () => {
    await admin.query('CREATE TABLE locked (id int PRIMARY KEY, n int); INSERT INTO locked VALUES (1, 0), (2, 0)');
    await admin.query('CREATE TABLE log (id int)');
    const rival = new pg.Client(connection);
    await rival.connect();
    const task = await startTask({ ...target, 'flush.retry.delay.ms': '20', 'batch.size': '1' });
    const set = (id) => sinkRecord('log', { id: [Schema.INT32_SCHEMA, id] });
    try {
      // A trigger makes the sink lock row 1 and then row 2 while the rival locks them in the opposite order.
      await admin.query(`CREATE FUNCTION take() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
        UPDATE locked SET n = n + 1 WHERE id = NEW.id; RETURN NEW; END $$;
        CREATE TRIGGER take AFTER INSERT ON log FOR EACH ROW EXECUTE FUNCTION take()`);
      await rival.query("SET deadlock_timeout = '10s'");
      await rival.query('BEGIN');
      await rival.query('UPDATE locked SET n = n + 10 WHERE id = 2');
      const writing = task.put([set(1), set(2)]);
      while ((await rows(`SELECT 1 FROM pg_locks WHERE NOT granted AND pid <> pg_backend_pid()`)).length === 0) {
        await new Promise((resolve) => setTimeout(resolve, 10));
      }
      await rival.query('UPDATE locked SET n = n + 10 WHERE id = 1');
      await rival.query('COMMIT');
      await writing;
      await task.flush([]);
    } finally {
      await rival.end();
      await task.stop();
    }
    assert.deepEqual(await rows('SELECT id FROM log ORDER BY id'), [['1'], ['2']]);
    assert.deepEqual(await rows('SELECT id, n FROM locked ORDER BY id'), [['1', '11'], ['2', '11']]);
  });

  test('reconnects after the server drops an idle connection', async () => {
    await admin.query('CREATE TABLE resumed (id int PRIMARY KEY)');
    const row = (id) => sinkRecord('resumed', { id: [Schema.INT32_SCHEMA, id] });
    const task = await startTask({ ...target, 'flush.retry.delay.ms': '20' });
    try {
      await task.put([row(1)]);
      await task.flush([]);
      const killed = await rows(`SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = '${scope}'`);
      assert.equal(killed.length, 1);
      await new Promise((resolve) => setTimeout(resolve, 100));
      await task.put([row(2)]);
      await task.flush([]);
    } finally {
      await task.stop();
    }
    assert.deepEqual(await rows('SELECT id FROM resumed ORDER BY id'), [['1'], ['2']]);
  });

  test('truncates only for envelope truncate events when enabled', async () => {
    await admin.query('CREATE TABLE emptied (id int); INSERT INTO emptied VALUES (1)');
    const row = Schema.struct([{ name: 'id', schema: Schema.INT32_SCHEMA }], { optional: true });
    const source = Schema.struct([], { optional: true });
    const envelope = Envelope.defineSchema().withRecord(row).withSource(source).withName('emptied.Envelope').build();
    const truncate = () => keyed('emptied', envelope.schema, envelope.truncate(null, 0));
    await write(target, [truncate()]);
    assert.equal((await rows('SELECT * FROM emptied')).length, 1);
    await write({ ...target, 'truncate.enabled': 'true' }, [truncate()]);
    assert.equal((await rows('SELECT * FROM emptied')).length, 0);
  });
});

describe('JDBC sink on MySQL', { skip: !mysqlHost }, () => {
  const connection = {
    host: mysqlHost,
    port: Number(process.env.DEBEZIUM_TEST_MYSQL_PORT ?? 3306),
    user: process.env.DEBEZIUM_TEST_MYSQL_USER ?? 'root',
    password: process.env.DEBEZIUM_TEST_MYSQL_PASSWORD ?? '',
  };
  const database = process.env.DEBEZIUM_TEST_MYSQL_DATABASE ?? scope;
  const target = {
    'connection.url': `jdbc:mysql://${connection.host}:${connection.port}/${database}`,
    'connection.username': connection.user,
    'connection.password': connection.password,
    'collection.name.format': `${scope}_\${topic}`,
  };
  let admin;
  const query = async (sql) => (await admin.query({ sql: sql.replaceAll('#', `${scope}_`), rowsAsArray: true }))[0];

  before(async () => {
    admin = await mysql.createConnection({
      ...connection, ssl: { rejectUnauthorized: false }, dateStrings: true, supportBigNumbers: true, bigNumberStrings: true, multipleStatements: true, timezone: 'Z',
    });
    await admin.query(`CREATE DATABASE IF NOT EXISTS \`${database}\``);
    await admin.query(`USE \`${database}\``);
    await admin.query("SET SESSION time_zone = '+00:00'");
  });
  after(async () => {
    if (database === scope) await admin.query(`DROP DATABASE \`${scope}\``);
    else {
      const [tables] = await admin.query({
        sql: 'SELECT table_name FROM information_schema.tables WHERE table_schema = ? AND table_name LIKE ?', rowsAsArray: true,
      }, [database, `${scope.replaceAll('_', '\\_')}%`]);
      for (const [table] of tables) await admin.query(`DROP TABLE \`${table}\``);
    }
    await admin.end();
  });

  const wkb = Buffer.from('0101000000000000000000f83f00000000000000c0', 'hex');
  const cases = [
    ['date', logical('int32', 'io.debezium.time.Date'), 20_001, '2024-10-05'],
    ['time(6)', logical('int64', 'io.debezium.time.MicroTime'), -3_020_399_000_000n, '-838:59:59.000000'],
    ['time(3)', logical('int32', 'org.apache.kafka.connect.data.Time'), 1, '00:00:00.001'],
    ['datetime(6)', logical('int64', 'io.debezium.time.MicroTimestamp'), 1_700_000_000_123_456n, '2023-11-14 22:13:20.123456'],
    ['datetime(6)', logical('int64', 'io.debezium.time.NanoTimestamp'), 1_700_000_000_123_456_000n, '2023-11-14 22:13:20.123456'],
    ['datetime(3)', logical('int64', 'io.debezium.time.Timestamp'), 1_700_000_000_123n, '2023-11-14 22:13:20.123'],
    ['timestamp(6)', logical('string', 'io.debezium.time.ZonedTimestamp'), '2024-07-01T12:00:00.000001+02:00', '2024-07-01 10:00:00.000001'],
    ['datetime(6)', logical('string', 'io.debezium.time.ZonedTimestamp'), '2024-07-01T12:00:00+02:00', '2024-07-01 10:00:00.000000'],
    ['time(0)', logical('string', 'io.debezium.time.ZonedTime'), '10:11:12Z', '10:11:12'],
    ['decimal(10,2)', logical('bytes', 'org.apache.kafka.connect.data.Decimal', { scale: '2' }), new Uint8Array([4, 210]), '12.34'],
    ['decimal(40,5)', variableDecimal, new Struct(variableDecimal).put('scale', 5).put('value', unscaled(-12_345_678_901_234_567_890_123_456_789n)), '-123456789012345678901234.56789'],
    ['varbinary(5)', logical('bytes'), new Uint8Array([0, 255, 39]), Buffer.from([0, 255, 39])],
    ['bit(10)', logical('bytes', 'io.debezium.data.Bits', { length: '10' }), new Uint8Array([0b101, 0b10]), Buffer.from([0b10, 0b101])],
    ['bit(1)', logical('boolean'), true, Buffer.from([1])],
    ['tinyint(1)', logical('boolean'), true, 1],
    ['json', logical('string', 'io.debezium.data.Json'), '{"a": "it\'s \\\\ \\"q\\""}', { a: 'it\'s \\ "q"' }],
    ['json', Schema.array(text, { optional: true }), ['a', 'b'], ['a', 'b']],
    ['json', Schema.map(Schema.STRING_SCHEMA, text, { optional: true }), { k: 'v' }, { k: 'v' }],
    ['varchar(40)', text, 'back\\slash \'quote\' \n ? 😀', 'back\\slash \'quote\' \n ? 😀'],
    ['bigint', logical('int64'), 9_223_372_036_854_775_807n, '9223372036854775807'],
    ['year', logical('int32', 'io.debezium.time.Year'), 2024, 2024],
    ['geometry', Geometry.schema(), Geometry.createValue(Geometry.schema(), wkb, 4326), Buffer.concat([Buffer.from([0xe6, 0x10, 0, 0]), wkb])],
  ];

  test('writes every logical type to the matching column type', async () => {
    const wrong = [];
    for (const [index, [type, schema, value, expected]] of cases.entries()) {
      await query(`CREATE TABLE #types_${index} (v ${type})`);
      const label = `${schema.name ?? schema.type} ${String(value)} -> ${type}`;
      try {
        await write(target, [sinkRecord(`types_${index}`, { v: [schema, value] })]);
        const actual = type === 'geometry'
          ? (await query(`SELECT CAST(v AS BINARY) FROM #types_${index}`))[0][0]
          : (await query(`SELECT v FROM #types_${index}`))[0][0];
        assert.deepEqual(actual, expected);
      } catch (error) {
        wrong.push(`${label}: ${error.message}`);
      }
    }
    assert.deepEqual(wrong, []);
  });

  test('creates a usable column for every logical type', async () => {
    const wrong = [];
    for (const [index, [, schema, value]] of cases.entries()) {
      try {
        await write({ ...target, 'schema.evolution': 'basic' }, [sinkRecord(`made_${index}`, { v: [schema, value] })]);
        assert.equal(Number((await query(`SELECT v IS NULL FROM #made_${index}`))[0][0]), 0);
      } catch (error) {
        wrong.push(`${schema.name ?? schema.type} ${String(value)}: ${error.message}`);
      }
    }
    assert.deepEqual(wrong, []);
  });

  test('rejects a value that MySQL cannot represent', async () => {
    await query('CREATE TABLE #special (v double)');
    await assert.rejects(write(target, [sinkRecord('special', { v: [logical('float64'), Number.NaN] })]), /cannot store NaN/);
  });

  test('accepts credentials from JDBC URL parameters', async () => {
    await query('CREATE TABLE #login (id int)');
    await write({
      'collection.name.format': target['collection.name.format'],
      'connection.url': `${target['connection.url']}?user=${encodeURIComponent(connection.user)}&password=${encodeURIComponent(connection.password)}`,
    }, [sinkRecord('login', { id: [Schema.INT32_SCHEMA, 1] })]);
    assert.deepEqual(await query('SELECT id FROM #login'), [[1]]);
  });

  test('deletes only the row with exactly the same large key', async () => {
    await query('CREATE TABLE #big (id bigint PRIMARY KEY); INSERT INTO #big VALUES (9007199254740992), (9007199254740993)');
    await write({ ...target, ...upsert }, [keyed('big', null, null, idKey(9_007_199_254_740_993n, 'id', Schema.INT64_SCHEMA))]);
    assert.deepEqual(await query('SELECT id FROM #big'), [['9007199254740992']]);
  });

  test('creates tables, keeps keys that differ by case, and adds columns', async () => {
    const config = { ...target, ...upsert, 'schema.evolution': 'basic' };
    const row = (code, extra = {}) => sinkRecord('created', {
      code: [Schema.STRING_SCHEMA, code], price: [variableDecimal, variable(2, [4, 210])],
      at: [logical('int64', 'io.debezium.time.MicroTimestamp'), 1_700_000_000_123_456n], ...extra,
    }, idKey(code, 'code', Schema.STRING_SCHEMA));
    const count = Schema.primitive('int32', { defaultValue: 7 });
    await write(config, [row('abc'), row('ABC'), row('new', { count: [count, 8] }), row('last')]);
    assert.deepEqual(await query('SELECT code, CAST(price AS CHAR), at, count FROM #created ORDER BY code'), [
      ['ABC', '12.340000000000000000000000000000', '2023-11-14 22:13:20.123456', 7],
      ['abc', '12.340000000000000000000000000000', '2023-11-14 22:13:20.123456', 7],
      ['last', '12.340000000000000000000000000000', '2023-11-14 22:13:20.123456', 7],
      ['new', '12.340000000000000000000000000000', '2023-11-14 22:13:20.123456', 8],
    ]);
  });

  test('reconnects after the server drops an idle connection', async () => {
    await query('CREATE TABLE #resumed (id int PRIMARY KEY)');
    const row = (id) => sinkRecord('resumed', { id: [Schema.INT32_SCHEMA, id] });
    const [[before]] = await query('SELECT COALESCE(MAX(id), 0) FROM information_schema.processlist');
    const task = await startTask({ ...target, 'flush.retry.delay.ms': '20' });
    try {
      await task.put([row(1)]);
      await task.flush([]);
      let connections = [];
      // The server reports the commit shortly before it lists the connection as idle.
      for (let attempt = 0; attempt < 100 && connections.length === 0; attempt++) {
        connections = await query(`SELECT id FROM information_schema.processlist
          WHERE id > ${before} AND db = '${database}' AND command = 'Sleep'`);
      }
      assert.equal(connections.length, 1);
      await query(`KILL ${connections[0][0]}`);
      await new Promise((resolve) => setTimeout(resolve, 100));
      await task.put([row(2)]);
      await task.flush([]);
    } finally {
      await task.stop();
    }
    assert.deepEqual(await query('SELECT id FROM #resumed ORDER BY id'), [[1], [2]]);
  });
});
