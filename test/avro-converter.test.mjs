import assert from 'node:assert/strict';
import { test } from 'node:test';
import { AvroConverter, Schema, Struct } from '../dist/index.js';

test('round trips change events with the same named record before and after', async (t) => {
  const schemas = new Map();
  t.mock.method(globalThis, 'fetch', async (_url, options) => {
    if (options?.method === 'POST') {
      const { schema } = JSON.parse(options.body);
      schemas.set(1, schema);
      return Response.json({ id: 1 });
    }
    return Response.json({ schema: schemas.get(1) });
  });
  const row = Schema.struct([{ name: 'id', schema: Schema.INT32_SCHEMA }], { name: 'app.Row', optional: true });
  const envelope = Schema.struct([
    { name: 'before', schema: row }, { name: 'after', schema: row },
  ], { name: 'app.Envelope' });
  const value = new Struct(envelope)
    .put('before', new Struct(row).put('id', 1))
    .put('after', new Struct(row).put('id', 2));
  const writer = new AvroConverter();
  const reader = new AvroConverter();
  writer.configure({ 'schema.registry.url': 'http://registry.example' }, false);
  reader.configure({ 'schema.registry.url': 'http://registry.example' }, false);
  const bytes = await writer.fromConnectDataAsync('events', envelope, value);
  const definition = JSON.parse(schemas.get(1));
  assert.deepEqual(definition.fields[1].type, ['null', 'app.Row']);
  const decoded = await reader.toConnectDataAsync('events', bytes);
  assert.equal(decoded.value.get('before').get('id'), 1);
  assert.equal(decoded.value.get('after').get('id'), 2);
  writer.close();
  reader.close();
});
