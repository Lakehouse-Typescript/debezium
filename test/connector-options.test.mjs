import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { Schema } from '../dist/connect/data.js';
import { createBuiltInConnectorRegistry, JdbcServerSink } from '../dist/index.js';
import { temporalConversion } from '../dist/relational/temporal-precision.js';

const postgres = {
  'connector.class': 'postgres', 'database.hostname': 'localhost', 'database.user': 'user', 'database.dbname': 'app',
  'topic.prefix': 'app',
};

async function started(config, use) {
  const { connector } = createBuiltInConnectorRegistry().create('postgres', config);
  await connector.start(config, {});
  try {
    await use(connector.delegate.options);
  } finally {
    await connector.stop();
  }
}

test('Connect properties reach the PostgreSQL connector', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'debezium-options-'));
  try {
    const files = Object.fromEntries(['ca', 'cert', 'key'].map((name) => [name, join(directory, name)]));
    for (const [name, path] of Object.entries(files)) await writeFile(path, name);
    await started({
      ...postgres, 'schema.include.list': 'sales,hr_.*', 'message.key.columns': 'sales\\.orders:id,region', 'skipped.operations': 'none',
      'errors.max.retries': '3', 'unavailable.value.placeholder': 'n/a', 'snapshot.lock.timeout.ms': '50',
      'time.precision.mode': 'connect', 'heartbeat.action.query': 'SELECT 1',
      'snapshot.select.statement.overrides': 'sales.orders', 'snapshot.select.statement.overrides.sales.orders': 'SELECT 1',
      'database.sslmode': 'verify-ca', 'database.sslrootcert': files.ca, 'database.sslcert': files.cert, 'database.sslkey': files.key,
    }, (options) => {
      assert.deepEqual(options.schemaIncludeList, ['hr_.*', 'sales']);
      assert.deepEqual(options.messageKeyColumns[0].columnNames, ['id', 'region']);
      assert.equal(options.skippedOperations.size, 0);
      assert.equal(options.reconnect.maxRetries, 3);
      assert.equal(options.unavailableValuePlaceholder, 'n/a');
      assert.equal(options.snapshotLockTimeoutMs, 50);
      assert.equal(options.timePrecisionMode, 'connect');
      assert.equal(options.heartbeatActionQuery, 'SELECT 1');
      assert.deepEqual({ ...options.snapshotSelectStatementOverrides }, { 'sales.orders': 'SELECT 1' });
      const { ca, cert, key, rejectUnauthorized, checkServerIdentity } = options.connection.ssl;
      assert.deepEqual([ca, cert, key].map(String), ['ca', 'cert', 'key']);
      assert.equal(rejectUnauthorized, true);
      assert.equal(checkServerIdentity(), undefined);
    });
  } finally {
    await rm(directory, { recursive: true });
  }
  await started(postgres, (options) => assert.deepEqual([...options.skippedOperations], ['t'], 'Debezium skips truncates'));
  for (const [name, value] of [['skipped.operations', 'none,c'], ['time.precision.mode', 'exact'], ['message.key.columns', 'orders'],
    ['database.sslrootcert', '/missing/root.crt'], ['snapshot.select.statement.overrides', 'sales.orders']]) {
    await assert.rejects(started({ ...postgres, 'database.sslmode': 'verify-full', [name]: value }, () => undefined), undefined, name);
  }
});

test('warns about options that have no effect', async () => {
  const warnings = [];
  const listener = (warning) => { if (warning.code === 'DEBEZIUM_UNUSED_OPTIONS') warnings.push(warning.message); };
  process.on('warning', listener);
  try {
    await started({
      ...postgres, 'snapshot.max.threads': '4', 'table.inclde.list': 'typo', transforms: 'route', 'transforms.route.type': 'x',
      'key.converter': 'y', 'column.mask.with.4.chars': 'a.b.c', converters: 'flag', 'flag.type': 'io.debezium.connector.binlog.converters.TinyIntOneToBooleanConverter', 'flag.selector': 'a.b', name: 'orders',
    }, () => undefined);
    await new Promise((resolve) => setImmediate(resolve));
  } finally {
    process.off('warning', listener);
  }
  assert.equal(warnings.length, 1);
  assert.match(warnings[0], /do(?:es)? not use these options: snapshot\.max\.threads, table\.inclde\.list$/);
});

test('represents dates and times in every precision mode', () => {
  const schema = (type, name) => Schema.primitive(type, { name: `io.debezium.time.${name}`, optional: true, version: 1 });
  const convert = (mode, type, name, value) => {
    const conversion = temporalConversion(schema(type, name), mode);
    return conversion === null ? null : [conversion.schema.name.replace(/^.*\./, ''), conversion.schema.type, conversion.convert(value)];
  };
  assert.equal(convert('adaptive', 'int32', 'Date', 1), null);
  assert.equal(convert('microseconds', 'string', 'ZonedTimestamp', 'x'), null);
  assert.deepEqual(convert('connect', 'int32', 'Date', 1), ['Date', 'int32', 1]);
  assert.deepEqual(convert('connect', 'int64', 'MicroTime', 1999n), ['Time', 'int32', 1]);
  assert.deepEqual(convert('connect', 'int64', 'MicroTimestamp', -1n), ['Timestamp', 'int64', -1n]);
  assert.deepEqual(convert('microseconds', 'int64', 'Timestamp', 5), ['MicroTimestamp', 'int64', 5000n]);
  assert.deepEqual(convert('adaptive_time_microseconds', 'int32', 'Time', 5), ['MicroTime', 'int64', 5000n]);
  assert.equal(convert('adaptive_time_microseconds', 'int64', 'Timestamp', 5), null);
  assert.deepEqual(convert('nanoseconds', 'int64', 'MicroTimestamp', 5n), ['NanoTimestamp', 'int64', 5000n]);
  assert.deepEqual(convert('isostring', 'int32', 'Date', 0), ['IsoDate', 'string', '1970-01-01Z']);
  assert.deepEqual(convert('isostring', 'int64', 'MicroTime', 3_723_000_100n), ['IsoTime', 'string', '01:02:03.0001Z']);
  assert.deepEqual(convert('isostring', 'int64', 'MicroTimestamp', -1n), ['IsoTimestamp', 'string', '1969-12-31T23:59:59.999999Z']);
  assert.deepEqual(convert('isostring', 'int32', 'Date', 2_147_483_647)[2], '+5881580-07-11Z');
  assert.deepEqual([-719_529, -719_528, 0, 19_782, 2_932_897].map((days) => convert('isostring', 'int32', 'Date', days)[2]),
    ['-0001-12-31Z', '0000-01-01Z', '1970-01-01Z', '2024-02-29Z', '+10000-01-01Z']);
  assert.deepEqual(convert('isostring', 'int64', 'MicroTime', 86_400_000_000n)[2], '00:00:00Z');
  assert.deepEqual(convert('connect', 'int64', 'MicroTimestamp', 9_223_372_036_854_775_807n)[2], 9_223_372_036_825_200_000n);
  const array = temporalConversion(Schema.array(schema('int32', 'Date'), { optional: true }), 'isostring');
  assert.deepEqual(array.convert([[0, null], [1, 2]]), [['1970-01-01Z', null], ['1970-01-02Z', '1970-01-03Z']]);
});

test('Connect properties reach the MySQL, SQL Server, MongoDB and Oracle connectors', async () => {
  const connection = { 'database.hostname': 'localhost', 'database.user': 'user', 'database.password': 'x', 'topic.prefix': 'app' };
  const optionsOf = async (name, config) => {
    const { connector } = createBuiltInConnectorRegistry().create(name, config);
    await connector.start(config, {});
    try {
      return connector.delegate.options;
    } finally {
      await connector.stop();
    }
  };
  const mysql = { ...connection, 'database.server.id': '5' };
  const defaults = await optionsOf('mysql', mysql);
  assert.equal(defaults.preferTls, true);
  assert.equal(defaults.connection.ssl.rejectUnauthorized, false);
  assert.equal(defaults.maxTransactionEvents, Number.POSITIVE_INFINITY);
  assert.deepEqual([...defaults.skippedOperations], ['t']);
  const configured = await optionsOf('mysql', {
    ...mysql, 'database.ssl.mode': 'verify_identity', 'errors.max.retries': '0', 'time.precision.mode': 'connect',
    'decimal.handling.mode': 'string', 'bigint.unsigned.handling.mode': 'long', 'binary.handling.mode': 'hex',
    'heartbeat.interval.ms': '7', 'max.queue.size': '9', 'max.transaction.events': '11', 'snapshot.locking.mode': 'none',
    'column.exclude.list': 'a\\.b\\.c', 'skipped.operations': 'c,u',
    'snapshot.select.statement.overrides': 'a.b', 'snapshot.select.statement.overrides.a.b': 'SELECT * FROM a.b WHERE c',
  });
  assert.equal(configured.preferTls, false);
  assert.deepEqual([configured.connection.ssl.rejectUnauthorized, configured.connection.ssl.verifyIdentity], [true, true]);
  assert.equal(configured.reconnect.maxRetries, 0);
  assert.deepEqual([configured.timePrecisionMode, configured.decimalHandlingMode, configured.bigintUnsignedHandlingMode,
    configured.binaryHandlingMode, configured.snapshotLockingMode], ['connect', 'string', 'long', 'hex', 'none']);
  assert.deepEqual([configured.heartbeatIntervalMs, configured.maxQueueSize, configured.maxTransactionEvents], [7, 9, 11]);
  assert.deepEqual([...configured.skippedOperations], ['c', 'u']);
  assert.equal(configured.columnExclude.length, 1);
  assert.equal(configured.snapshotSelectStatementOverrides.get('a.b'), 'SELECT * FROM a.b WHERE c');

  const sqlServer = await optionsOf('sqlserver', { ...connection, 'database.names': 'shop', 'errors.max.retries': '2', 'max.transaction.events': '11' });
  assert.deepEqual([sqlServer.connection.database, sqlServer.reconnect.maxRetries, sqlServer.maxTransactionEvents], ['shop', 2, 11]);
  await assert.rejects(optionsOf('sqlserver', { ...connection, 'database.names': 'shop,hr' }), /one connector for each database/);
  await assert.rejects(optionsOf('sqlserver', connection), /database\.names must name/);
  const mongo = await optionsOf('mongodb', { 'mongodb.connection.string': 'mongodb://localhost', 'topic.prefix': 'app', 'errors.max.retries': '2' });
  assert.equal(mongo.reconnect.maxRetries, 2);
  const oracle = await optionsOf('oracle', { ...connection, 'database.dbname': 'ORCL', 'max.transaction.events': '11' });
  assert.equal(oracle.maxTransactionEvents, 11);
});

test('Debezium Server rejects row keys made of Kafka offsets', async () => {
  const jdbc = new JdbcServerSink({ 'connection.url': 'jdbc:postgresql://localhost/x', 'primary.key.mode': 'kafka' });
  await assert.rejects(async () => jdbc.start(), /needs Kafka offsets/);
});
