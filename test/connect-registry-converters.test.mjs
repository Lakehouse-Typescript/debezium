import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { test } from 'node:test';
import {
  AvroConverter, JsonSchemaConverter, ProtobufConverter, RetriableConnectError, Schema, Struct,
} from '../dist/index.js';

const avsc = createRequire(import.meta.url)('avsc');

function registry(t) {
  const schemas = [];
  t.mock.method(globalThis, 'fetch', async (url, options) => {
    if (options?.method === 'POST') {
      const { schema } = JSON.parse(options.body);
      if (!schemas.includes(schema)) schemas.push(schema);
      return Response.json({ id: schemas.indexOf(schema) + 1 });
    }
    return Response.json({ schema: schemas[Number(/\d+$/.exec(new URL(url).pathname)[0]) - 1] });
  });
  return schemas;
}

function avroConverter() {
  const converter = new AvroConverter();
  converter.configure({ 'schema.registry.url': 'http://registry.example' }, false);
  return converter;
}

test('data written before a column was added can be read with the new Avro schema', async (t) => {
  const schemas = registry(t);
  const converter = avroConverter();
  const id = { name: 'id', schema: Schema.INT32_SCHEMA };
  const before = Schema.struct([id], { name: 'app.Row' });
  const after = Schema.struct([
    id,
    { name: 'note', schema: new Schema('string', { optional: true }) },
    { name: 'level', schema: new Schema('int32', { optional: true, defaultValue: 7 }) },
    { name: 'token', schema: new Schema('bytes', { defaultValue: Buffer.from([0, 255]) }) },
  ], { name: 'app.Row' });
  const old = await converter.fromConnectDataAsync('rows', before, new Struct(before).put('id', 1));
  await converter.fromConnectDataAsync('rows', after, new Struct(after).put('id', 2).put('token', Buffer.alloc(0)));
  const [writer, reader] = schemas.map((schema) => avsc.Type.forSchema(JSON.parse(schema), { wrapUnions: false }));
  const row = reader.fromBuffer(Buffer.from(old).subarray(5), reader.createResolver(writer));
  assert.deepEqual([row.id, row.note, row.level, [...row.token]], [1, null, 7, [0, 255]]);
  converter.close();
});

test('Avro keeps null apart from a default and int64 defaults exact', async (t) => {
  const schemas = registry(t);
  const converter = avroConverter();
  const schema = Schema.struct([
    { name: 'level', schema: new Schema('int32', { optional: true, defaultValue: 7 }) },
    { name: 'serial', schema: new Schema('int64', { defaultValue: 9007199254740993n }) },
  ], { name: 'app.Row' });
  const bytes = await converter.fromConnectDataAsync('rows', schema,
    new Struct(schema).put('level', null).put('serial', 9007199254740995n));
  assert.match(schemas[0], /"default":9007199254740993[,}]/);
  const { value } = await converter.toConnectDataAsync('rows', bytes);
  assert.equal(value.get('level'), null);
  assert.equal(value.get('serial'), 9007199254740995n);
  converter.close();
});

for (const Converter of [AvroConverter, JsonSchemaConverter, ProtobufConverter]) {
  test(`${Converter.name} reports an unreachable registry as retriable, but not a rejected schema`, async (t) => {
    const schema = Schema.struct([{ name: 'id', schema: Schema.INT32_SCHEMA }], { name: 'app.Row' });
    const converter = new Converter();
    converter.configure({ 'schema.registry.url': 'http://registry.example' }, false);
    const convert = () => converter.fromConnectDataAsync('rows', schema, new Struct(schema).put('id', 1));
    const fetch = t.mock.method(globalThis, 'fetch', async () => { throw new TypeError('fetch failed'); });
    await assert.rejects(convert(), RetriableConnectError);
    fetch.mock.mockImplementation(async () => new Response('busy', { status: 503 }));
    await assert.rejects(convert(), RetriableConnectError);
    fetch.mock.mockImplementation(async () => Response.json({ error_code: 409, message: 'incompatible' }, { status: 409 }));
    await assert.rejects(convert(), (error) => !(error instanceof RetriableConnectError));
    converter.close();
  });
}

test('Avro root bytes match Confluent framing, even when they resemble a length prefix', async (t) => {
  const schemas = registry(t);
  const writer = avroConverter(), reader = avroConverter();
  for (const schema of [Schema.BYTES_SCHEMA, null]) {
    for (const data of [Buffer.alloc(0), Buffer.of(4, 0, 255), Buffer.of(0, 0, 1, 2)]) {
      const bytes = await writer.fromConnectDataAsync('raw', schema, data);
      assert.deepEqual(bytes.subarray(5), data);
      const result = await reader.toConnectDataAsync('raw', bytes);
      bytes.fill(0);
      assert.deepEqual(result.value, data);
      assert.equal(result.schema.type, 'bytes');
    }
  }
  const source = Buffer.of(12, 34);
  const pending = writer.fromConnectDataAsync('pending', null, source);
  source.fill(0);
  assert.deepEqual((await pending).subarray(5), Buffer.of(12, 34));
  assert.equal(await writer.fromConnectDataAsync('raw', Schema.BYTES_SCHEMA, null), null);
  assert.equal(schemas.length, 2);
  const optional = Schema.BYTES_SCHEMA.withOptional(true);
  const union = await writer.fromConnectDataAsync('raw', optional, Buffer.of(42));
  assert.deepEqual([...union.subarray(5)], [2, 2, 42]);
  assert.deepEqual((await reader.toConnectDataAsync('raw', union)).value, Buffer.of(42));
  writer.close();
  reader.close();
});

test('legacy byte framing is explicit and resets when reconfiguring the converter', async (t) => {
  registry(t);
  const converter = avroConverter();
  const config = { 'schema.registry.url': 'http://registry.example' };
  converter.configure({ ...config, 'legacy.bytes.framing': true }, false);
  const legacy = await converter.fromConnectDataAsync('raw', Schema.BYTES_SCHEMA, Buffer.of(42));
  assert.deepEqual([...legacy.subarray(5)], [2, 42]);
  assert.deepEqual((await converter.toConnectDataAsync('raw', legacy)).value, Buffer.of(42));
  converter.configure(config, false);
  assert.deepEqual((await converter.toConnectDataAsync('raw', legacy)).value, Buffer.of(2, 42));
  converter.close();
});

test('Avro exposes source decimal precision, local timestamps and instants to generic readers', async (t) => {
  const schemas = registry(t);
  const writer = avroConverter(), reader = avroConverter();
  const row = Schema.struct([
    { name: 'amount', schema: Schema.primitive('bytes', {
      name: 'org.apache.kafka.connect.data.Decimal', version: 1, parameters: { 'connect.decimal.precision': '8', scale: '2' },
    }) },
    { name: 'day', schema: Schema.primitive('int32', { name: 'io.debezium.time.Date' }) },
    { name: 'stamp', schema: Schema.primitive('int64', { name: 'io.debezium.time.MicroTimestamp' }) },
    { name: 'instant', schema: Schema.primitive('int64', { name: 'org.apache.kafka.connect.data.Timestamp' }) },
    { name: 'duration', schema: Schema.primitive('int64', { name: 'io.debezium.time.MicroTime' }) },
  ], { name: 'orders.Value' });
  const value = new Struct(row).put('amount', Buffer.of(251, 46)).put('day', -1)
    .put('stamp', -123456n).put('instant', -123n).put('duration', -1n);
  const frame = await writer.fromConnectDataAsync('orders', row, value);
  const fields = JSON.parse(schemas[0]).fields;
  assert.deepEqual(fields.map(field => field.type.logicalType),
    ['decimal', 'date', 'local-timestamp-micros', 'timestamp-millis', undefined]);
  assert.deepEqual([fields[0].type.precision, fields[0].type.scale], [8, 2]);
  const decoded = await reader.toConnectDataAsync('orders', frame);
  assert.ok(decoded.schema.equals(row));
  for (const field of fields) {
    assert.deepEqual(decoded.value.get(field.name), value.get(field.name));
  }
  writer.close();
  reader.close();
});

test('Avro reads native decimal parameters and preserves fixed scale through re-encoding', async (t) => {
  const schemas = registry(t);
  const converter = avroConverter();
  const native = { type: 'record', name: 'Order', fields: [
    { name: 'amount', type: { type: 'bytes', logicalType: 'decimal', precision: 12, scale: 3 } },
    { name: 'fixed', type: { type: 'fixed', name: 'Cost', size: 4, logicalType: 'decimal', precision: 8, scale: 2 } },
    { name: 'old', type: ['null', 'Cost'], default: null },
    { name: 'day', type: { type: 'int', logicalType: 'date' } },
    { name: 'local', type: { type: 'long', logicalType: 'local-timestamp-micros' } },
  ] };
  schemas.push(JSON.stringify(native));
  const fixed = Buffer.from('fffffb2e', 'hex');
  const payload = avsc.Type.forSchema(native, { wrapUnions: false }).toBuffer({
    amount: Buffer.of(251, 46), fixed, old: fixed, day: -1, local: -987654,
  });
  const { schema, value } = await converter.toConnectDataAsync('orders', Buffer.concat([Buffer.of(0, 0, 0, 0, 1), payload]));
  for (const [name, precision, scale] of [['amount', 12, 3], ['fixed', 8, 2], ['old', 8, 2]]) {
    const field = schema.field(name).schema;
    assert.equal(field.name, 'org.apache.kafka.connect.data.Decimal');
    assert.equal(field.parameters['connect.decimal.precision'], String(precision));
    assert.equal(field.parameters.scale, String(scale));
  }
  assert.equal(schema.field('day').schema.name, 'org.apache.kafka.connect.data.Date');
  assert.equal(schema.field('local').schema.name, 'io.debezium.time.MicroTimestamp');
  assert.deepEqual(value.get('old'), fixed);
  const roundtrip = await converter.fromConnectDataAsync('orders', schema, value);
  const fields = JSON.parse(schemas[1]).fields;
  assert.deepEqual(fields.slice(0, 2).map(field => field.type.precision), [12, 8]);
  assert.deepEqual((await converter.toConnectDataAsync('orders', roundtrip)).value.get('fixed'), fixed);
  converter.close();
});

test('Avro codec reuse keeps writer subjects, schemas and mutable defaults separate', async (t) => {
  const schemas = registry(t);
  const converter = avroConverter();
  const initial = Buffer.of(7);
  const row = Schema.struct([
    { name: 'flag', schema: Schema.primitive('bytes', { defaultValue: initial }) },
  ], { name: 'Event' });
  const value = new Struct(row);
  const first = await converter.fromConnectDataAsync('a', row, value);
  const second = await converter.fromConnectDataAsync('b', row, value);
  assert.deepEqual(second, first);
  assert.equal(globalThis.fetch.mock.callCount(), 2);
  initial[0] = 8;
  const changed = await converter.fromConnectDataAsync('a', row, value);
  assert.equal(schemas.length, 2);
  const original = await converter.toConnectDataAsync('a', first);
  original.schema.field('flag').schema.defaultValue[0] = 0;
  const reread = await converter.toConnectDataAsync('a', first);
  assert.deepEqual(reread.schema.field('flag').schema.defaultValue, Buffer.of(7));
  assert.deepEqual(reread.value.get('flag'), Buffer.of(7));
  assert.deepEqual((await converter.toConnectDataAsync('a', changed)).value.get('flag'), Buffer.of(8));
  converter.close();
});

test('Avro accepts larger scales from PostgreSQL and keeps declared precision in Connect', async (t) => {
  const schemas = registry(t);
  const converter = avroConverter();
  const decimal = Schema.primitive('bytes', {
    name: 'org.apache.kafka.connect.data.Decimal', parameters: { 'connect.decimal.precision': '2', scale: '4' },
  });
  const bytes = await converter.fromConnectDataAsync('price', decimal, Buffer.of(42));
  const definition = JSON.parse(schemas[0]);
  assert.deepEqual([definition.precision, definition.scale], [4, 4]);
  const { schema, value } = await converter.toConnectDataAsync('price', bytes);
  assert.ok(schema.equals(decimal));
  assert.deepEqual(value, Buffer.of(42));
  await assert.rejects(converter.fromConnectDataAsync('bad', Schema.primitive('bytes', {
    name: decimal.name, parameters: { 'connect.decimal.precision': '0', scale: '2' },
  }), Buffer.of(0)), /precision/);
  converter.close();
});
