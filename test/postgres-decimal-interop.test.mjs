import assert from 'node:assert/strict';
import test from 'node:test';
import { AvroConverter } from '../dist/connect/avro-converter.js';
import { JsonConverter } from '../dist/connect/converter.js';
import { PostgresConnectRecordBuilder } from '../dist/postgres/connect-record.js';
import { normalizePostgresOptions } from '../dist/postgres/config.js';
import { EMPTY_POSTGRES_TYPE_MAPPINGS, parsePostgresTextValue } from '../dist/postgres/pgoutput.js';
import { attachChangeRecordSchemaMetadata } from '../dist/postgres/record-schema-metadata.js';

test('encodes PostgreSQL numeric and money with their declared Connect scales', () => {
  const numericType = (precision, scale) => 4 + (precision << 16) + (scale & 0x7ff);
  const mappings = { ...EMPTY_POSTGRES_TYPE_MAPPINGS, lcMonetary: 'en_US.UTF-8', moneyScale: 2 };
  const parse = (oid, modifier, value) => parsePostgresTextValue(oid, modifier, value, x => x, mappings);
  const columns = [
    { name: 'fixed', nativeType: 1700, nativeTypeModifier: numericType(5, 2) },
    { name: 'rounded', nativeType: 1700, nativeTypeModifier: numericType(2, -3) },
    { name: 'variable', nativeType: 1700, nativeTypeModifier: -1 },
    { name: 'money', nativeType: 790, nativeTypeModifier: -1 },
  ];
  const record = attachChangeRecordSchemaMetadata({
    topic: 'test.public.orders', key: null,
    value: {
      before: null, after: {
        fixed: parse(1700, columns[0].nativeTypeModifier, '1.20'),
        rounded: parse(1700, columns[1].nativeTypeModifier, '12000'),
        variable: parse(1700, -1, '1.2300'),
        money: parse(790, -1, '$12.30'),
      },
      op: 'c', ts_ms: 0,
      source: { name: 'test', db: 'db', schema: 'public', table: 'orders', ts_ms: 0 },
    },
  }, { keyFields: [], valueFields: columns });
  const options = normalizePostgresOptions({
    connection: { database: 'db' }, slotName: 'slot', publicationName: 'pub', topicPrefix: 'test',
  });
  const result = new PostgresConnectRecordBuilder(options).build(record, {}, null, []);
  const encoded = new JsonConverter().fromConnectData(record.topic, result.valueSchema, result.value);
  const { payload } = JSON.parse(Buffer.from(encoded).toString());
  assert.deepEqual(payload.after, {
    fixed: 'eA==', rounded: 'DA==', variable: { scale: 4, value: 'MAw=' }, money: 'BM4=',
  });
  assert.equal(record.value.after.rounded.scale, -3);
});

test('PostgreSQL Avro change records expose declared decimal and local timestamp precision', async (t) => {
  const columns = [
    { name: 'amount', nativeType: 1700, nativeTypeModifier: 4 + (8 << 16) + 2 },
    { name: 'placed', nativeType: 1114, nativeTypeModifier: 6 },
    { name: 'day', nativeType: 1082, nativeTypeModifier: -1 },
  ];
  const after = Object.fromEntries(columns.map(({ name, nativeType, nativeTypeModifier }, i) =>
    [name, parsePostgresTextValue(nativeType, nativeTypeModifier,
      ['-12.34', '1969-12-31 23:59:59.876544', '1969-12-31'][i], x => x)]));
  const record = attachChangeRecordSchemaMetadata({
    topic: 'test.public.orders', key: null,
    value: {
      before: null, after, op: 'c', ts_ms: 0,
      source: { name: 'test', db: 'db', schema: 'public', table: 'orders', ts_ms: 0 },
    },
  }, { keyFields: [], valueFields: columns });
  const options = normalizePostgresOptions({
    connection: { database: 'db' }, slotName: 'slot', publicationName: 'pub', topicPrefix: 'test',
  });
  const built = new PostgresConnectRecordBuilder(options).build(record, {}, null, []);
  let registered;
  t.mock.method(globalThis, 'fetch', async (_url, options) => {
    registered = JSON.parse(JSON.parse(options.body).schema);
    return Response.json({ id: 1 });
  });
  const converter = new AvroConverter();
  converter.configure({ 'schema.registry.url': 'http://registry.example' }, false);
  const bytes = await converter.fromConnectDataAsync(record.topic, built.valueSchema, built.value);
  const valueType = type => Array.isArray(type) ? type.find(branch => branch !== 'null') : type;
  const fields = valueType(registered.fields.find(field => field.name === 'before').type).fields;
  const [amount, stamp, day] = fields.map(field => valueType(field.type));
  assert.deepEqual([amount.logicalType, amount.precision, amount.scale], ['decimal', 8, 2]);
  assert.equal(stamp.logicalType, 'local-timestamp-micros');
  assert.equal(day.logicalType, 'date');
  const decoded = (await converter.toConnectDataAsync(record.topic, bytes)).value.get('after');
  assert.deepEqual(decoded.get('amount'), Buffer.from('fb2e', 'hex'));
  assert.equal(decoded.get('placed'), -123456n);
  assert.equal(decoded.get('day'), -1);
  converter.close();
});
