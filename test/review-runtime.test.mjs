import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import test from 'node:test';
import {
  ConfigDefinition, ConnectorRegistry, ConnectWorker, Envelope, HttpServerSink, MongoDbSinkConnector,
  Schema, SinkRecord, SinkWorker, SourceRecord, Struct, TimezoneConverter,
} from '../dist/index.js';
import { normalizeJdbcSinkOptions } from '../dist/jdbc/config.js';
import { resolveJdbcSinkChange } from '../dist/jdbc/records.js';
import { SqlServerConnection } from '../dist/sqlserver/connection.js';

test('failed sink writes never commit offsets when error tolerance is all', async () => {
  const failure = new Error('temporary write failure');
  const commits = [];
  const partition = { topic: 'events', partition: 0 };
  const record = new SinkRecord({ topic: 'events', kafkaPartition: 0, kafkaOffset: 7n, value: 'data' });
  const task = { start() {}, async put() { throw failure; }, stop() {} };
  const worker = new SinkWorker({
    connector: { version: () => 'test', start() {}, stop() {}, taskConfigs: () => [{}], taskFactory: () => ({ create: () => task }) },
    config: { topics: 'events', 'errors.tolerance': 'all' },
    source: {
      async run(_subscription, handlers) {
        await handlers.onPartitionsAssigned([partition]);
        await handlers.processRecords([record]);
      },
      async commitOffsets(offsets) { commits.push(...offsets); },
      pause() {}, resume() {}, stop() {}, close() {},
    },
  });
  await assert.rejects(worker.run(), failure);
  assert.deepEqual(commits, []);
});

test('HTTP sink rejects redirects and does not acknowledge the record', async () => {
  let redirected = 0;
  const server = createServer((request, response) => {
    if (request.url === '/target') { redirected++; response.end('ok'); return; }
    response.writeHead(302, { location: '/target' });
    response.end();
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const sink = new HttpServerSink({ url: `http://127.0.0.1:${server.address().port}/source`, retries: 1 });
  const acknowledged = [];
  try {
    sink.start();
    await assert.rejects(sink.writeBatch([{ value: { id: 1 } }], (record) => acknowledged.push(record)));
    assert.equal(redirected, 0);
    assert.deepEqual(acknowledged, []);
  } finally {
    sink.close();
    await new Promise((resolve) => server.close(resolve));
  }
});

test('saving a redacted connector config retains its original secret', async () => {
  const seen = [];
  const definition = new ConfigDefinition([{ name: 'credential', type: 'password', required: true }]);
  const registry = new ConnectorRegistry([{
    name: 'example', kind: 'source',
    create(config) {
      seen.push(config?.credential);
      return { version: () => 'test', configDefinition: () => definition, start() {}, stop() {},
        taskConfigs: () => [], taskFactory: () => ({ create() {} }) };
    },
  }]);
  const worker = await ConnectWorker.open({ registry });
  try {
    await worker.addConnector({
      name: 'example', initialState: 'STOPPED',
      config: { 'connector.class': 'example', credential: 'secret', topic: 'one' },
    });
    const redacted = worker.getConnectorConfig('example');
    assert.equal(redacted.credential, '[hidden]');
    await worker.updateConnectorConfig('example', { ...redacted, topic: 'two' });
    assert.equal(seen.at(-1), 'secret');
    await worker.patchConnectorConfig('example', { credential: '[hidden]', topic: 'three' });
    assert.equal(seen.at(-1), 'secret');
    await assert.rejects(worker.updateConnectorConfig('example', {
      'connector.class': 'different', credential: '[hidden]',
    }), /Provide a value for sensitive configuration/);
  } finally {
    await worker.close();
  }
});

test('SQL Server can construct a pool from frozen configuration', async () => {
  const config = Object.freeze({
    server: 'localhost', database: 'app', options: Object.freeze({ encrypt: false }),
    pool: Object.freeze({ min: 0, max: 1 }),
  });
  const connection = new SqlServerConnection('app', config);
  await connection.close();
  assert.equal(Object.isFrozen(config.options), true);
});

test('MongoDB writes keyed documents and treats flat op fields as data', async () => {
  const writes = [];
  const collection = { async bulkWrite(operations) { writes.push(...operations); }, async deleteMany() { throw new Error('Unexpected truncate'); } };
  const client = { async connect() {}, async close() {}, db: () => ({ collection: () => collection }) };
  const connector = new MongoDbSinkConnector({ createClient: () => client });
  connector.start({
    'mongodb.connection.string': 'mongodb://localhost', 'sink.database': 'app',
    'primary.key.mode': 'record_key', 'batch.size': '1', 'truncate.enabled': 'true',
  }, {});
  const task = connector.taskFactory().create();
  await task.start({}, {});
  const keySchema = Schema.struct([{ name: 'id', schema: Schema.INT32_SCHEMA }]);
  const valueSchema = Schema.struct([{ name: 'op', schema: Schema.STRING_SCHEMA }, { name: 'name', schema: Schema.STRING_SCHEMA }]);
  try {
    await task.put([new SinkRecord({
      topic: 'app.items', kafkaPartition: 0, kafkaOffset: 1n,
      keySchema, key: new Struct(keySchema).put('id', 7),
      valueSchema, value: new Struct(valueSchema).put('op', 't').put('name', 'seven'),
    })]);
    await task.flush([]);
    assert.deepEqual(writes, [{ replaceOne: {
      filter: { _id: { id: 7 } }, replacement: { _id: { id: 7 }, op: 't', name: 'seven' }, upsert: true,
    } }]);
  } finally {
    await task.stop();
    connector.stop();
  }
});

test('MongoDB keeps only the unwritten tail across multi-batch puts and retries', async () => {
  const writes = [];
  let failAt = 0;
  const collection = {
    async bulkWrite(operations) {
      if (writes.length === failAt) throw new Error('write failed');
      writes.push(operations.map(({ replaceOne }) => replaceOne.filter._id.id));
    },
  };
  const client = { async connect() {}, async close() {}, db: () => ({ collection: () => collection }) };
  const connector = new MongoDbSinkConnector({ createClient: () => client });
  connector.start({
    'mongodb.connection.string': 'mongodb://localhost', 'sink.database': 'app',
    'primary.key.mode': 'record_key', 'batch.size': '3',
  }, {});
  const task = connector.taskFactory().create();
  await task.start({}, {});
  const schema = Schema.struct([{ name: 'id', schema: Schema.INT32_SCHEMA }]);
  const record = (id) => new SinkRecord({
    topic: 'app.items', kafkaPartition: 0, kafkaOffset: BigInt(id),
    keySchema: schema, key: new Struct(schema).put('id', id),
    valueSchema: schema, value: new Struct(schema).put('id', id),
  });
  try {
    await task.put([record(1)]);
    const poll = [2, 3, 4, 5, 6, 7].map(record);
    await assert.rejects(task.put(poll), /write failed/);
    failAt = 1;
    await assert.rejects(task.put(poll), /write failed/);
    assert.deepEqual(writes, [[1, 2, 3]]);
    failAt = -1;
    await task.flush([]);
    assert.deepEqual(writes, [[1, 2, 3]]);
    await task.put(poll);
    await task.put([8, 9, 10, 11, 12, 13, 14].map(record));
    assert.deepEqual(writes, [[1, 2, 3], [2, 3, 4], [5, 6, 7], [8, 9, 10], [11, 12, 13]]);
    await task.flush([]);
    assert.deepEqual(writes.at(-1), [14]);
  } finally {
    await task.stop();
    connector.stop();
  }
});

test('JDBC only truncates for an envelope operation', () => {
  const options = normalizeJdbcSinkOptions({
    'connection.url': 'postgresql://localhost/app', 'truncate.enabled': 'true',
  });
  const flatSchema = Schema.struct([{ name: 'op', schema: Schema.STRING_SCHEMA }]);
  const make = (valueSchema, value) => new SinkRecord({
    topic: 'app.items', kafkaPartition: 0, kafkaOffset: 0n, valueSchema, value,
  });
  const flat = make(flatSchema, new Struct(flatSchema).put('op', 't'));
  assert.equal(resolveJdbcSinkChange(flat, options).operation, 'write');
  const row = flatSchema.withOptional();
  const source = Schema.struct([], { optional: true });
  const envelope = Envelope.defineSchema().withRecord(row).withSource(source).withName('app.Envelope').build();
  const truncate = make(envelope.schema, envelope.truncate(null, 0));
  assert.equal(resolveJdbcSinkChange(truncate, options).operation, 'truncate');
});

test('timezone conversion reads timestamps as wall clock time in the target zone at every precision', () => {
  const row = Schema.struct([
    { name: 'ms', schema: Schema.primitive('int64', { name: 'io.debezium.time.Timestamp' }) },
    { name: 'us', schema: Schema.primitive('int64', { name: 'io.debezium.time.MicroTimestamp' }) },
    { name: 'ns', schema: Schema.primitive('int64', { name: 'io.debezium.time.NanoTimestamp' }) },
  ], { optional: true });
  const source = Schema.struct([{ name: 'ts_ms', schema: Schema.INT64_SCHEMA }]);
  const envelope = Envelope.defineSchema().withRecord(row).withSource(source).withName('app.Envelope').build();
  for (const [zone, seconds] of [['+02:00', 7200n], ['-05:00', -18000n]]) {
    const value = envelope.read(new Struct(row).put('ms', 0n).put('us', 0n).put('ns', 0n),
      new Struct(source).put('ts_ms', 0n), 0);
    const record = new SourceRecord({
      sourcePartition: { server: 'test' }, sourceOffset: { pos: 1 }, topic: 'app.items',
      valueSchema: envelope.schema, value,
    });
    new TimezoneConverter({ 'converted.timezone': zone }).apply(record);
    const after = value.get('after');
    assert.equal(after.get('ms'), -seconds * 1000n);
    assert.equal(after.get('us'), -seconds * 1_000_000n);
    assert.equal(after.get('ns'), -seconds * 1_000_000_000n);
    assert.equal(value.get('source').get('ts_ms'), 0n);
  }
});
