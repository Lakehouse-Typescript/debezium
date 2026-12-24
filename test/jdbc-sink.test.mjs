import assert from 'node:assert/strict';
import test from 'node:test';
import { Envelope, JdbcSinkConnector, Schema, SinkRecord, SinkWorker, Struct } from '../dist/index.js';
import {
  createPostgresDialect, createSqlServerDialect, FieldNameTransformation, normalizeConnectionUrl, normalizeJdbcSinkOptions,
  resolveJdbcSinkChange,
} from '../dist/jdbc/index.js';

const idSchema = Schema.struct([{ name: 'id', schema: Schema.INT32_SCHEMA }]);
const idRecord = (id, options = {}) => new SinkRecord({
  topic: 'events', kafkaPartition: 0, kafkaOffset: BigInt(id), valueSchema: idSchema, value: new Struct(idSchema).put('id', id), ...options,
});
const base = { 'connection.url': 'fake://localhost/db', topics: 'events' };

function fakeProvider(execute, options = {}) {
  const log = [];
  let connections = 0;
  const provider = {
    name: 'fake', schemes: ['fake'], dialect: createPostgresDialect(false),
    async connect() {
      connections++;
      return {
        async begin() { log.push('begin'); },
        async execute(sql, parameters) { log.push(parameters); await execute?.(sql, parameters, log); },
        async commit() { log.push('commit'); },
        async rollback() { log.push('rollback'); },
        async close() { log.push('close'); },
      };
    },
    ...options,
  };
  return { provider, log, connections: () => connections };
}

async function startTask(provider, config = {}) {
  const connector = new JdbcSinkConnector({ providers: [provider] });
  connector.start({ ...base, ...config }, {});
  const task = connector.taskFactory().create();
  await task.start({}, {});
  return task;
}

test('a sink worker does not commit offsets for a batch that failed during flush', async () => {
  const { provider } = fakeProvider(() => { throw new Error('constraint violated'); });
  const partition = { topic: 'events', partition: 0 };
  const committed = [];
  const worker = new SinkWorker({
    connector: new JdbcSinkConnector({ providers: [provider] }), config: base,
    source: {
      async run(_subscription, handlers) {
        await handlers.onPartitionsAssigned([partition]);
        await handlers.processRecords([idRecord(7)]);
      },
      async commitOffsets(offsets) { committed.push(...offsets); },
      pause() {}, resume() {}, async stop() {}, async close() {},
    },
  });
  await assert.rejects(worker.run());
  assert.deepEqual(committed, []);
});

test('transient errors replay every uncommitted record on a new transaction', async () => {
  let failures = 1;
  const { provider, log } = fakeProvider((_sql, [id]) => {
    if (id === 3 && failures-- > 0) throw new Error('deadlock');
  }, { classifyError: () => 'retriable' });
  const task = await startTask(provider, { 'batch.size': '2', 'flush.retry.delay.ms': '0' });
  await task.put([idRecord(1), idRecord(2)]);
  await task.put([idRecord(3)]);
  await task.flush([]);
  await task.stop();
  assert.deepEqual(log, ['begin', [1], [2], [3], 'rollback', 'begin', [1], [2], [3], 'commit', 'close']);
});

test('a lost connection is replaced and retries are bounded', async () => {
  const { provider, connections } = fakeProvider(() => { throw new Error('gone'); }, { classifyError: () => 'disconnected' });
  const task = await startTask(provider, { 'flush.max.retries': '2', 'flush.retry.delay.ms': '0' });
  await task.put([idRecord(1)]);
  await assert.rejects(async () => { await task.flush([]); }, /gone/);
  assert.equal(connections(), 3);
  await task.stop();
});

test('tombstones and disabled deletes do not need key fields', () => {
  const tombstone = idRecord(1, { valueSchema: null, value: null });
  const resolve = (config, record) => resolveJdbcSinkChange(record, normalizeJdbcSinkOptions({ ...base, ...config })).operation;
  assert.equal(resolve({ 'primary.key.mode': 'record_value', 'delete.enabled': 'true' }, tombstone), 'ignore');
  assert.equal(resolve({ 'primary.key.mode': 'record_key' }, tombstone), 'ignore');
  const headers = [{ key: 'id', schema: Schema.INT32_SCHEMA, value: 1 }];
  const byHeader = { 'primary.key.mode': 'record_header', 'primary.key.fields': 'id', 'delete.enabled': 'true' };
  assert.equal(resolve(byHeader, tombstone), 'ignore');
  assert.equal(resolve(byHeader, idRecord(1, { valueSchema: null, value: null, headers })), 'delete');
});

test('column naming renames the key of a tombstone like the key of its row', () => {
  const keySchema = Schema.struct([{ name: 'orderId', schema: Schema.INT32_SCHEMA }]);
  const key = new Struct(keySchema).put('orderId', 1);
  const naming = new FieldNameTransformation({ 'column.naming.style': 'snake_case' });
  const options = normalizeJdbcSinkOptions({ ...base, 'primary.key.mode': 'record_key', 'delete.enabled': 'true' });
  const keyColumns = (record) => resolveJdbcSinkChange(naming.apply(record), options).keyColumns;
  assert.deepEqual(keyColumns(idRecord(1, { keySchema, key })), ['order_id']);
  assert.deepEqual(keyColumns(idRecord(1, { keySchema, key, valueSchema: null, value: null })), ['order_id']);
});

test('source placeholders name the table exactly and never drop flattened rows', () => {
  const options = normalizeJdbcSinkOptions({ ...base, 'collection.name.format': 't_${source.table}' });
  const source = Schema.struct([{ name: 'table', schema: Schema.STRING_SCHEMA }]);
  const envelope = Envelope.defineSchema().withRecord(idSchema.withOptional()).withSource(source).withName('events.Envelope').build();
  const value = envelope.create(new Struct(idSchema.withOptional()).put('id', 1), new Struct(source).put('table', "a$$b$&'"), 0);
  assert.equal(resolveJdbcSinkChange(idRecord(1, { valueSchema: envelope.schema, value }), options).table.name, "t_a$$b$&'");
  assert.throws(() => resolveJdbcSinkChange(idRecord(1), options), /source block/);
  assert.equal(resolveJdbcSinkChange(idRecord(1, { valueSchema: null, value: null }), options).operation, 'ignore');
});

test('credentials survive in the connection URL', () => {
  const password = 'p%40ss:/?#%zz é';
  const url = new URL(normalizeConnectionUrl('jdbc:postgresql://localhost/db', 'us%er', password));
  assert.equal(decodeURIComponent(url.password), password);
  assert.equal(decodeURIComponent(url.username), 'us%er');
});

test('schema evolution is rejected for targets that cannot apply it', () => {
  const errors = new JdbcSinkConnector().validate({ ...base, 'connection.url': 'sqlserver://localhost/db', 'schema.evolution': 'basic' });
  assert.match(errors[0].message, /schema\.evolution=basic is not supported/);
  assert.equal(new JdbcSinkConnector().validate({ ...base, 'connection.url': 'mysql://localhost/db', 'use.time.zone': 'Mars' }).length, 1);
});

test('SQL Server receives literals that do not depend on the session language', () => {
  const dialect = createSqlServerDialect(false);
  const bind = (type, name, value) => dialect.bindValue({ name: 'v', schema: Schema.primitive(type, { name }), value }, undefined, 'UTC');
  assert.equal(bind('int32', 'io.debezium.time.Date', 20_001), '20241005');
  assert.equal(bind('int64', 'io.debezium.time.NanoTimestamp', 1_700_000_000_123_456_789n), '2023-11-14T22:13:20.1234567');
});
