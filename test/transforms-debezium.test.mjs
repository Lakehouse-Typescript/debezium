import assert from 'node:assert/strict';
import test from 'node:test';
import {
  ContentBasedRouter, Envelope, EventRouter, ExtractNewRecordState, PartitionRouting, Schema, SourceRecord, Struct,
  TimescaleDb, TimezoneConverter, ToLogicalTopicRouter,
} from '../dist/index.js';

const optional = (type, options = {}) => Schema.primitive(type, { optional: true, ...options });
const named = (type, name) => optional(type, { name, version: 1 });
const struct = (fields, options) => Schema.struct(Object.entries(fields).map(([name, schema]) => ({ name, schema })), options);
const fill = (schema, values) => Object.entries(values).reduce((result, [name, value]) => result.put(name, value), new Struct(schema));
const sourceSchema = struct({ schema: optional('string'), table: optional('string'), ts_ms: optional('int64') });
const createRecord = (fields, values, options = {}) => {
  const row = struct(fields, { optional: true, name: 'srv.public.orders.Value' });
  const envelope = Envelope.defineSchema().withRecord(row).withSource(sourceSchema).withName('srv.public.orders.Envelope').build();
  const after = fill(row, values);
  const source = fill(sourceSchema, { schema: options.schema ?? 'public', table: options.table ?? 'orders', ts_ms: 5n });
  return new SourceRecord({
    sourcePartition: {}, sourceOffset: {}, topic: 'srv.public.orders', valueSchema: envelope.schema,
    value: options.deleted ? envelope.delete(after, source, 1) : envelope.create(after, source, 1), ...options.record,
  });
};
const types = (schema) => Object.fromEntries(schema.fields.map((field) => [field.name, field.schema.type]));

const outboxFields = {
  id: optional('string'), aggregatetype: optional('string'), aggregateid: optional('string'), type: optional('string'),
  payload: optional('string'), at: named('int64', 'io.debezium.time.MicroTimestamp'), version: optional('int32'), part: optional('int32'),
};
const outbox = (config, values, record = {}) => new EventRouter(config).apply(createRecord(outboxFields, {
  id: 'e1', aggregatetype: 'Order', aggregateid: '7', type: 'created', payload: '{}', at: null, version: null, part: null, ...values,
}, { record }));

test('EventRouter expands a JSON payload and keeps large integers exact', () => {
  const expand = (payload, config = {}) => outbox({ 'table.expand.json.payload': 'true', ...config }, { payload });
  const { value, valueSchema } = expand('{"id":1,"big":9007199254740993,"price":1.0,"ok":true,"tags":["a"],"none":null,"empty":[],"items":[{"a":1},{"b":"x"}]}');
  assert.deepEqual(types(valueSchema), {
    id: 'int32', big: 'int64', price: 'float64', ok: 'boolean', tags: 'array', items: 'array',
  });
  assert.equal(value.get('big'), 9_007_199_254_740_993n);
  assert.deepEqual(value.get('items').map((item) => [item.get('a'), item.get('b')]), [[1, null], [null, 'x']]);
  assert.deepEqual(types(expand('{"none":null,"empty":[]}', {
    'table.json.payload.null.behavior': 'optional_bytes', 'table.json.payload.empty.array.behavior': 'optional_string',
  }).valueSchema), { none: 'bytes', empty: 'array' });
  assert.equal(expand('{"a":[1,"x"]}').value, '{"a":[1,"x"]}');
  assert.equal(expand('not json').value, 'not json');
});

test('EventRouter leaves the partition to the producer unless a field sets it', () => {
  assert.equal(outbox({}, {}, { kafkaPartition: 3 }).kafkaPartition, null);
  const config = { 'table.fields.additional.placement': 'part:partition' };
  assert.equal(outbox(config, { part: 4 }, { kafkaPartition: 3 }).kafkaPartition, 4);
  assert.equal(outbox(config, { part: null }, { kafkaPartition: 3 }).kafkaPartition, null);
});

test('EventRouter accepts null versions, empty routes and timestamps before 1970', () => {
  const wrapped = outbox({ 'table.fields.additional.placement': 'type:envelope', 'table.field.event.schema.version': 'version' }, {});
  assert.equal(wrapped.valueSchema.version, undefined);
  assert.equal(wrapped.valueSchema.name, 'srv.public.orders.Order.Value');
  assert.equal(outbox({}, { aggregatetype: '' }).topic, 'outbox.event.');
  assert.equal(outbox({ 'table.field.event.timestamp': 'at' }, { at: -1n }).timestamp, -1);
});

test('ExtractNewRecordState returns a required row schema', () => {
  const plain = new ExtractNewRecordState().apply(createRecord({ id: Schema.INT32_SCHEMA }, { id: 1 }));
  assert.equal(plain.valueSchema.optional, false);
  assert.equal(plain.value.schema, plain.valueSchema);
  const again = new ExtractNewRecordState({ 'add.fields': 'op' }).apply(createRecord({ id: Schema.INT32_SCHEMA }, { id: 1 }));
  assert.equal(again.valueSchema.optional, false);
  assert.equal(again.value.get('__op'), 'c');
});

test('ExtractNewRecordState keeps NULL columns that have a default', () => {
  const fields = { id: Schema.INT32_SCHEMA, city: optional('string', { defaultValue: 'Berlin' }) };
  const city = (config, options) => new ExtractNewRecordState({ 'replace.null.with.default': 'false', ...config })
    .apply(createRecord(fields, { id: 1, city: null }, options)).value.get('city');
  assert.equal(city({ 'delete.tombstone.handling.mode': 'rewrite' }), null);
  assert.equal(city({ 'delete.tombstone.handling.mode': 'rewrite' }, { deleted: true }), null);
  assert.equal(city({ 'add.fields': 'op', 'replace.null.with.default': 'true' }), null);
});

test('PartitionRouting picks the partitions that Java Debezium picks', () => {
  const fields = {
    amount: optional('bytes', { name: 'org.apache.kafka.connect.data.Decimal', version: 1, parameters: { scale: '2' } }),
    day: named('int32', 'org.apache.kafka.connect.data.Date'), bytes: optional('bytes'),
    city: optional('string', { defaultValue: 'Berlin' }),
  };
  const values = { amount: Buffer.from([0xfb, 0x2e]), day: 19_000, bytes: Buffer.from([1, 2, 0xff]), city: null };
  // Recorded from io.debezium.transforms.partitions.PartitionRouting 3.8.0.Final.
  const expected = {
    java: { amount: 445_396, day: 493_310, bytes: 28_893, city: 302_914 },
    murmur: { amount: 110_607, day: 890_270, bytes: 245_977, city: 816_764 },
  };
  for (const [hash, partitions] of Object.entries(expected)) {
    for (const [field, partition] of Object.entries(partitions)) {
      const router = new PartitionRouting({
        'partition.payload.fields': `after.${field}`, 'partition.topic.num': '1000000', 'partition.hash.function': hash,
      });
      assert.equal(router.apply(createRecord(fields, values)).kafkaPartition, partition, `${hash} ${field}`);
    }
  }
});

test('TimezoneConverter converts zoned timestamps of every year', () => {
  const convert = (zone, text) => new TimezoneConverter({ 'converted.timezone': zone })
    .apply(createRecord({ at: named('string', 'io.debezium.time.ZonedTimestamp') }, { at: text })).value.get('after').get('at');
  assert.equal(convert('Europe/Berlin', '2024-07-01T10:00:00.123456Z'), '2024-07-01T12:00:00.123456+02:00');
  assert.equal(convert('UTC', '2024-07-01T10:00:00+02:00'), '2024-07-01T08:00:00Z');
  assert.equal(convert('Europe/Berlin', '0099-06-01T00:00:00Z'), '0099-06-01T00:53:28+00:53:28');
  assert.equal(convert('Europe/Berlin', '-0044-03-15T00:00:00Z'), '-0044-03-15T00:53:28+00:53:28');
  assert.equal(convert('Europe/Berlin', '9999-12-31T23:59:59.999999Z'), '+10000-01-01T00:59:59.999999+01:00');
});

test('TimezoneConverter keeps infinity and converts timestamps beyond the range of Date', () => {
  const convert = (value) => new TimezoneConverter({ 'converted.timezone': '+02:00' })
    .apply(createRecord({ at: named('int64', 'io.debezium.time.MicroTimestamp') }, { at: value })).value.get('after').get('at');
  for (const infinity of [9_223_372_036_825_200_000n, -9_223_372_036_832_400_000n]) assert.equal(convert(infinity), infinity);
  assert.notEqual(new TimezoneConverter({ 'converted.timezone': 'Europe/Berlin' })
    .apply(createRecord({ at: named('int64', 'io.debezium.time.MicroTimestamp') }, { at: 9_000_000_000_000_000_000n }))
    .value.get('after').get('at'), 9_000_000_000_000_000_000n);
});

test('ToLogicalTopicRouter matches whole topics and writes the same unicode escapes as Java', () => {
  const route = (config) => new ToLogicalTopicRouter({ 'topic.replacement': '$1.all_shards', ...config })
    .apply(createRecord({ id: Schema.INT32_SCHEMA }, { id: 1 }));
  assert.equal(route({ 'topic.regex': '(srv|srv.public).*?' }).topic, 'srv.all_shards');
  assert.equal(route({ 'topic.regex': '(srv).(?:public|public.orders)' }).topic, 'srv.all_shards');
  assert.equal(route({ 'topic.regex': '(srv).*', 'topic.replacement': '$1.é_x', 'schema.name.adjustment.mode': 'avro_unicode' })
    .valueSchema.name, 'srv._u00e9_u005fx.Envelope');
});

test('ContentBasedRouter compares INT64 values with number literals and matches whole topics', () => {
  const route = (expression, config = {}) => new ContentBasedRouter({
    language: 'jsr223.graal.js', 'topic.expression': expression, ...config,
  }).apply(createRecord({ id: optional('int64') }, { id: 4n })).topic;
  assert.equal(route("value.after.id % 2 === 0 ? 'even' : 'odd'"), 'even');
  assert.equal(route("'routed'", { 'topic.regex': 'srv|srv.public.orders' }), 'routed');
});

const { DEBEZIUM_TEST_POSTGRES_HOST: host, DEBEZIUM_TEST_POSTGRES_PORT: port = '5432', DEBEZIUM_TEST_POSTGRES_DATABASE: database = 'postgres',
  DEBEZIUM_TEST_POSTGRES_USER: user = 'postgres', DEBEZIUM_TEST_POSTGRES_PASSWORD: password } = process.env;

test('TimescaleDb survives the loss of its idle connection', { skip: host === undefined }, async (context) => {
  const { default: pg } = await import('pg');
  const admin = new pg.Client({ host, port: Number(port), database, user, password });
  await admin.connect();
  const before = new Set((await admin.query('SELECT pid FROM pg_stat_activity')).rows.map(({ pid }) => pid));
  const transform = new TimescaleDb({
    'database.hostname': host, 'database.port': port, 'database.dbname': database, 'database.user': user,
    ...(password === undefined ? {} : { 'database.password': password }),
  });
  try {
    const record = createRecord({ id: optional('int32') }, { id: 1 }, { schema: '_timescaledb_internal', table: '_hyper_1_1_chunk' });
    const installed = (await admin.query("SELECT 1 FROM pg_extension WHERE extname = 'timescaledb'")).rows.length > 0;
    if (installed) return context.skip('needs a database without TimescaleDB');
    await assert.rejects(transform.applyAsync(record), /not installed/);
    const opened = (await admin.query("SELECT pid FROM pg_stat_activity WHERE datname = current_database() AND query LIKE '%timescaledb%' AND pid <> pg_backend_pid()"))
      .rows.map(({ pid }) => pid).filter((pid) => !before.has(pid));
    assert.equal(opened.length, 1);
    await admin.query('SELECT pg_terminate_backend($1)', [opened[0]]);
    await new Promise((resolve) => setTimeout(resolve, 300));
    await assert.rejects(transform.applyAsync(record), /not installed/);
  } finally {
    await transform.close();
    await admin.end();
  }
});
