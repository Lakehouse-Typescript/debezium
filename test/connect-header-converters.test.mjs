import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Schema, SimpleHeaderConverter, StringConverter, Struct } from '../dist/index.js';

const converter = new SimpleHeaderConverter();
const read = (text) => converter.toConnectHeader('t', 'h', Buffer.from(text));
const write = (schema, value) => Buffer.from(converter.fromConnectHeader('t', 'h', schema, value)).toString();
const logical = (type, name, parameters = {}) => new Schema(type, { name: `org.apache.kafka.connect.data.${name}`, version: 1, parameters });

const decimal = logical('bytes', 'Decimal', { scale: '2' });
const product = Schema.struct([
  { name: 'price', schema: decimal },
  { name: 'ratio', schema: Schema.FLOAT32_SCHEMA },
  { name: 'list', schema: Schema.array(Schema.FLOAT64_SCHEMA) },
  { name: 'none', schema: Schema.primitive('string', { optional: true }) },
]);
const price = Buffer.from([0x04, 0xd2]);
const value = new Struct(product).put('price', price).put('ratio', Math.fround(3.14)).put('list', [1, 1e10]);

// Expected texts are the output of the Kafka 4.1.1 converters.
test('headers are written as the text that Java writes', () => {
  assert.equal(write(decimal, price), '12.34');
  assert.equal(write(Schema.FLOAT32_SCHEMA, Math.fround(3.14)), '3.14');
  assert.equal(write(Schema.FLOAT64_SCHEMA, 2), '2.0');
  assert.equal(write(logical('int32', 'Date'), 19724), '2024-01-02');
  assert.equal(write(logical('int32', 'Time'), 36_672_123), '10:11:12.123Z');
  assert.equal(write(logical('int64', 'Timestamp'), 1_704_164_645_678n), '2024-01-02T03:04:05.678Z');
  assert.equal(write(product, value), '{"price":12.34,"ratio":3.14,"list":[1.0,1.0E10],"none":null}');
});

test('logical header values survive a round trip', () => {
  for (const text of [
    '3.14', '12345678901234567890123', '2024-01-02', '1969-12-31', '10:11:12.123Z', '2024-01-02T03:04:05.678Z',
    '[10:11:12.123Z]', '{"at":2024-01-02T03:04:05.678Z}', '1.5E+400', '.5',
  ]) {
    const { schema, value: parsed } = read(text);
    assert.equal(write(schema, parsed), text);
  }
});

test('a JSON header with values of different types stays readable', () => {
  const text = '{"op":"c","ts":1700000000000,"rate":2.51,"tags":["a",1,null],"ok":true}';
  const header = read(text);
  assert.deepEqual(header.value, new Map([
    ['op', 'c'], ['ts', 1_700_000_000_000n], ['rate', 2.51], ['tags', ['a', 1n, null]], ['ok', true],
  ]));
  assert.equal(write(header.schema, header.value), text);
});

test('text that only looks like a list or a map is a string', () => {
  for (const text of ['[INFO', '[a,b]', '{a:1}', '{"a":1', '[1,2] rows', '["\\u00e9"]']) {
    const header = read(text);
    assert.deepEqual([header.schema?.type, header.value], ['string', text]);
    assert.equal(write(header.schema, header.value), text);
  }
});

test('a number with a huge exponent is read without computing its digits', () => {
  const start = performance.now();
  assert.equal(write(read('1e99999999').schema, read('1e99999999').value), '1E+99999999');
  assert.ok(performance.now() - start < 1_000);
});

test('StringConverter writes decimals and floats as Java does', () => {
  const strings = new StringConverter();
  const text = (schema, data) => Buffer.from(strings.fromConnectData('t', schema, data)).toString();
  assert.equal(text(decimal, price), '12.34');
  assert.equal(text(Schema.FLOAT32_SCHEMA, Math.fround(3.14)), '3.14');
  assert.equal(text(Schema.FLOAT64_SCHEMA, 2), '2.0');
  assert.equal(text(product, value), 'Struct{price=12.34,ratio=3.14,list=[1.0, 1.0E10]}');
});
