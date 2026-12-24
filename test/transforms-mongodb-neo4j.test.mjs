import assert from 'node:assert/strict';
import test from 'node:test';
import {
  Envelope, ExtractNewDocumentState, MongoToRelationalMapper, Neo4jCudConverter, Neo4jDebeziumConverter, Schema, SourceRecord, Struct,
} from '../dist/index.js';

const optional = (type, options = {}) => Schema.primitive(type, { optional: true, ...options });
const named = (type, name, parameters = {}) => optional(type, { name, version: 1, parameters });
const struct = (fields, options) => Schema.struct(Object.entries(fields).map(([name, schema]) => ({ name, schema })), options);
const fill = (schema, values) => Object.entries(values).reduce((result, [name, value]) => result.put(name, value), new Struct(schema));
const source = (record) => new SourceRecord({ sourcePartition: {}, sourceOffset: {}, ...record });

const json = named('string', 'io.debezium.data.Json');
const mongoSource = struct({ db: optional('string'), collection: optional('string') });
const mongoEnvelope = struct({ before: json, after: json, op: Schema.STRING_SCHEMA, source: mongoSource }, { name: 'srv.app.items.Envelope' });
const mongoKey = struct({ id: Schema.STRING_SCHEMA }, { name: 'srv.app.items.Key' });
const mongoRecord = (value) => source({
  topic: 'srv.app.items', keySchema: mongoKey, key: fill(mongoKey, { id: '1' }), valueSchema: mongoEnvelope, value: fill(mongoEnvelope, {
    before: null, after: `{"_id":1,${value}}`, op: 'c', source: fill(mongoSource, { db: 'app', collection: 'items' }),
  }),
});
const extract = (value, config = {}) => new ExtractNewDocumentState(config).apply(mongoRecord(value));

test('ExtractNewDocumentState reads the legacy and strict JSON of the MongoDB connector', () => {
  assert.deepEqual([...extract('"v":{"$binary":"AQID","$type":"00"}').value.get('v')], [1, 2, 3]);
  assert.equal(extract('"v":{"$date":1489934400000}').value.get('v'), 1_489_934_400_000n);
  assert.equal(extract('"v":9007199254740993').value.get('v'), 9_007_199_254_740_993n);
  assert.equal(extract('"v":1.0').valueSchema.field('v').schema.type, 'float64');
  assert.equal(extract('"v":{"$timestamp":{"t":1565545664,"i":1}}').value.get('v'), 1_565_545_664_000n);
});

test('ExtractNewDocumentState writes the same unicode escapes as Java', () => {
  const names = extract('"a-b":1,"9x":2,"\u00e9":3', { 'field.name.adjustment.mode': 'avro_unicode' })
    .valueSchema.fields.map((field) => field.name);
  assert.deepEqual(names.slice(1), ['a_u002db', '_u0039x', '_u00e9']);
});

test('MongoToRelationalMapper maps fractional numbers and dates before 1970', () => {
  const map = (type, value, options = {}) => new MongoToRelationalMapper({
    'schema.mapping.app.items': JSON.stringify({ v: { path: '/v', type, ...options } }),
  }).apply(mongoRecord(`"v":${value}`)).value.get('after').get('v');
  assert.equal(map('float64', '1.5'), 1.5);
  assert.equal(map('string', '1.5'), '1.5');
  assert.deepEqual([...map('org.apache.kafka.connect.data.Decimal', '1.5', { scale: 2 })], [0, 150]);
  assert.equal(map('int64', '9007199254740993'), 9_007_199_254_740_993n);
  assert.equal(map('io.debezium.time.MicroTime', '{"$date":-3600000}'), 82_800_000_000n);
  assert.equal(map('io.debezium.time.ZonedTime', '{"$date":0}'), '00:00:00.000Z');
});

test('Neo4jCudConverter writes decimals, maps and temporal values like Java', () => {
  const row = struct({
    id: Schema.INT32_SCHEMA, price: named('bytes', 'org.apache.kafka.connect.data.Decimal', { scale: '2' }),
    prices: Schema.array(named('bytes', 'org.apache.kafka.connect.data.Decimal', { scale: '2' }), { optional: true }),
    tags: Schema.map(Schema.STRING_SCHEMA, optional('int32'), { optional: true }),
    clock: named('int64', 'io.debezium.time.MicroTime'), day: named('int32', 'io.debezium.time.Date'),
    at: named('int64', 'io.debezium.time.MicroTimestamp'),
  }, { optional: true, name: 'srv.public.orders.Value' });
  const table = struct({ schema: optional('string'), table: optional('string') });
  const envelope = Envelope.defineSchema().withRecord(row).withSource(table).withName('srv.public.orders.Envelope').build();
  const decimal = Buffer.from([0x04, 0xd2]);
  const value = envelope.create(fill(row, {
    id: 1, price: decimal, prices: [decimal], tags: new Map([['a', 1]]), clock: 3_723_000_000n, day: 2_932_897, at: 253_402_300_800_000_000n,
  }), fill(table, { schema: 'public', table: 'orders' }), 1);
  const result = new Neo4jCudConverter({ 'table.orders.node.labels': 'Order', 'table.orders.node.id.properties': 'id' })
    .apply(source({ topic: 'srv.public.orders', valueSchema: envelope.schema, value }));
  const [{ properties }] = JSON.parse(result.value);
  assert.deepEqual(properties, {
    price: '12.34', prices: [12.34], tags: '{"a":1}', clock: '01:02:03Z', day: '+10000-01-01', at: '+10000-01-01T00:00:00Z',
  });
});

test('Neo4jDebeziumConverter converts every ISO form that Neo4j writes', () => {
  const duration = struct({
    months: optional('int64'), days: optional('int64'), seconds: optional('int64'), nanoseconds: optional('int32'),
  }, { optional: true });
  const property = struct({
    type: Schema.STRING_SCHEMA, I64: optional('int64'), TLD: optional('string'), TLDT: optional('string'), TLT: optional('string'), TD: duration,
  }, { optional: true, name: 'org.neo4j.connectors.kafka.Neo4jPropertyType' });
  const properties = Schema.map(Schema.STRING_SCHEMA, property, { optional: true });
  const labels = Schema.array(Schema.STRING_SCHEMA, { optional: true });
  const side = struct({ labels, properties }, { optional: true });
  const state = struct({ before: side, after: side }, { optional: true });
  const personKeys = struct({ id: property }, { optional: true });
  const keys = struct({ Person: Schema.array(personKeys, { optional: true }) }, { optional: true });
  const event = struct({ elementId: optional('string'), eventType: optional('string'), operation: optional('string'), labels, keys, state });
  const change = struct({ id: optional('string'), txId: optional('int64'), seq: optional('int64'), event });
  const typed = (type, value) => fill(property, { type, [type]: value });
  const span = (seconds, nanoseconds) => typed('TD', fill(duration, { months: 0n, days: 0n, seconds, nanoseconds }));
  const id = typed('I64', 1n);
  const after = fill(side, { labels: ['Person'], properties: new Map(Object.entries({
    id, minute: typed('TLT', '01:02'), day: typed('TLD', '-0044-03-15'), late: typed('TLDT', '+10000-01-01T00:00:00'),
    short: span(-5n, 500_000_000), long: span(-3_700n, 1),
  })) });
  const value = fill(change, { id: 'x', txId: 5n, seq: 1n, event: fill(event, {
    elementId: 'e', eventType: 'NODE', operation: 'CREATE', labels: ['Person'],
    keys: fill(keys, { Person: [fill(personKeys, { id })] }), state: fill(state, { before: null, after }),
  }) });
  const result = new Neo4jDebeziumConverter().apply(source({ topic: 'neo4j', valueSchema: change, value }));
  const row = result.value.get('after');
  assert.deepEqual(['minute', 'day', 'late', 'short', 'long'].map((name) => row.get(name)),
    [3_720_000_000n, -735_525, 253_402_300_800_000n, 'P0DT-4.5S', 'P0DT-1H-1M-39.999999999S']);
});
