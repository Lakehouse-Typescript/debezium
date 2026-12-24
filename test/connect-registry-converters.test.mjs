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
