import assert from 'node:assert/strict';
import test from 'node:test';
import { AvroConverter, JsonConverter, ProtobufConverter, Schema, Struct } from '../dist/index.js';
import { PostgresConnectRecordBuilder } from '../dist/postgres/connect-record.js';
import { normalizePostgresOptions } from '../dist/postgres/config.js';
import { parsePostgresTextValue } from '../dist/postgres/pgoutput.js';
import { attachChangeRecordSchemaMetadata } from '../dist/postgres/record-schema-metadata.js';
import { normalizeOracleOptions } from '../dist/oracle/config.js';
import { OracleRecordBuilder } from '../dist/oracle/records.js';
import { Scn } from '../dist/oracle/scn.js';

test('PostgreSQL preserves temporal precision, bit strings, special floats and nested arrays', () => {
  const fields = [
    ['stamp', 1114, 6, '2020-01-01 00:00:00.123456'],
    ['zoned', 1184, 5, '2020-01-01 00:00:00.12345+00'],
    ['time', 1083, 4, '12:34:56.1234'],
    ['bit', 1560, 5, '10101'],
    ['varbit', 1562, 7, '1'],
    ['real', 700, -1, 'NaN'],
    ['double', 701, -1, 'Infinity'],
    ['array', 1007, -1, '{{1,2},{3,4}}'],
  ];
  const after = Object.fromEntries(fields.map(([name, oid, modifier, text]) =>
    [name, parsePostgresTextValue(oid, modifier, text, value => value)]));
  const record = attachChangeRecordSchemaMetadata({
    topic: 'test.public.items', key: null,
    value: {
      before: { ...after, array: [1, 2] }, after, op: 'u', ts_ms: 0,
      source: { name: 'test', db: 'db', schema: 'public', table: 'items', ts_ms: 0 },
    },
  }, { keyFields: [], valueFields: fields.map(([name, nativeType, nativeTypeModifier]) =>
    ({ name, nativeType, nativeTypeModifier })) });
  const options = normalizePostgresOptions({
    connection: { database: 'db' }, slotName: 'slot', publicationName: 'pub', topicPrefix: 'test',
  });
  const built = new PostgresConnectRecordBuilder(options).build(record, {}, null, []);
  assert.equal(built.value.get('after').get('stamp'), 1577836800123456n);
  assert.equal(built.value.get('after').get('time'), 45296123400n);
  assert.equal(built.value.get('after').get('zoned'), '2020-01-01T00:00:00.12345Z');
  const converter = new JsonConverter();
  const bytes = converter.fromConnectData(record.topic, built.valueSchema, built.value);
  const json = JSON.parse(Buffer.from(bytes).toString());
  const fieldsByName = Object.fromEntries(json.schema.fields.find(field => field.field === 'after').fields
    .map(field => [field.field, field]));
  assert.equal(fieldsByName.real.type, 'float');
  assert.equal(fieldsByName.double.type, 'double');
  assert.equal(fieldsByName.bit.parameters.length, '5');
  assert.equal(fieldsByName.varbit.type, 'bytes');
  assert.equal(json.payload.after.bit, 'FQ==');
  assert.equal(json.payload.after.varbit, 'AQ==');
  assert.equal(json.payload.after.real, 'NaN');
  assert.equal(json.payload.after.double, 'Infinity');
  assert.deepEqual(json.payload.after.array, [[1, 2], [3, 4]]);
  assert.deepEqual(json.payload.before.array, [1, 2]);
  const decoded = converter.toConnectData(record.topic, bytes).value.get('after');
  assert.ok(Number.isNaN(decoded.get('real')));
  assert.equal(decoded.get('double'), Infinity);
});

test('Oracle preserves the sign of fixed and variable scale decimals', () => {
  const options = normalizeOracleOptions({ connection: { user: 'test', connectString: 'test' }, topicPrefix: 'test' });
  const table = {
    schema: 'APP', name: 'ITEMS', primaryKey: [],
    columns: [
      { name: 'fixed', typeName: 'NUMBER', precision: 8, scale: 2, nullable: true, ordinal: 1 },
      { name: 'variable', typeName: 'NUMBER', precision: null, scale: null, nullable: true, ordinal: 2 },
    ],
  };
  const position = {
    eventScn: Scn.ONE, startScn: Scn.NULL, commitScn: Scn.NULL, snapshotScn: null,
    transactionId: null, sequence: null, rowId: null, redoSql: null, username: null,
  };
  const record = new OracleRecordBuilder(options, { server: 'test' }, 'db')
    .build(table, 'c', null, { fixed: '-12.34', variable: '-1.234e-2' }, position, 0);
  const after = record.value.get('after');
  assert.equal(after.get('fixed').toString('hex'), 'fb2e');
  assert.equal(after.get('variable').get('scale'), 5);
  assert.equal(after.get('variable').get('value').toString('hex'), 'fb2e');
});

for (const Converter of [AvroConverter, ProtobufConverter]) {
  test(`${Converter.name} round trips a change envelope with repeated named records`, async (t) => {
    const schemas = new Map();
    t.mock.method(globalThis, 'fetch', async (_url, options) => {
      if (options?.method === 'POST') {
        const definition = JSON.parse(options.body);
        schemas.set(1, definition);
        return Response.json({ id: 1 });
      }
      return Response.json(schemas.get(1));
    });
    const row = Schema.struct([
      { name: 'id', schema: Schema.INT32_SCHEMA },
      { name: 'measurement', schema: Schema.FLOAT64_SCHEMA },
    ], { name: 'app.Row', optional: true });
    const envelope = Schema.struct([
      { name: 'before', schema: row }, { name: 'after', schema: row },
    ], { name: 'app.Envelope' });
    const value = new Struct(envelope)
      .put('before', new Struct(row).put('id', 1).put('measurement', NaN))
      .put('after', new Struct(row).put('id', 2).put('measurement', Infinity));
    const writer = new Converter();
    const reader = new Converter();
    writer.configure({ 'schema.registry.url': 'http://registry.example' }, false);
    reader.configure({ 'schema.registry.url': 'http://registry.example' }, false);
    try {
      const bytes = await writer.fromConnectDataAsync('events', envelope, value);
      const decoded = await reader.toConnectDataAsync('events', bytes);
      assert.equal(decoded.value.get('before').get('id'), 1);
      assert.equal(decoded.value.get('after').get('id'), 2);
      assert.ok(Number.isNaN(decoded.value.get('before').get('measurement')));
      assert.equal(decoded.value.get('after').get('measurement'), Infinity);
    } finally {
      writer.close();
      reader.close();
    }
  });
}
