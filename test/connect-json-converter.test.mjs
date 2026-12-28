import assert from 'node:assert/strict';
import { test } from 'node:test';
import { ConnectDataError, JsonConverter, Schema, SchemaBuilder, Struct, parseConnectJson, stringifyConnectJson } from '../dist/index.js';

// Every expected text below was produced by Kafka 4.1.1's org.apache.kafka.connect.json.JsonConverter.

function roundTrip(json, config = {}) {
  const converter = new JsonConverter();
  converter.configure(config, false);
  const { schema, value } = converter.toConnectData('t', Buffer.from(json));
  return converter.fromConnectData('t', schema, value)?.toString() ?? null;
}

function payload(schema, value) {
  return new JsonConverter({ schemasEnable: false }).fromConnectData('t', schema, value).toString();
}

test('Connect JSON rejects malformed UTF-8 before decoding record or header identities', () => {
  const plain = new JsonConverter({ schemasEnable: false });
  const typed = new JsonConverter();
  for (const bytes of [[0x80], [0xff], [0xc2], [0xed, 0xa0, 0x80]]) {
    const key = Buffer.concat([Buffer.from('{"id":"'), Buffer.from(bytes), Buffer.from('"}')]);
    const envelope = Buffer.concat([Buffer.from('{"schema":null,"payload":'), key, Buffer.from('}')]);
    for (const read of [
      () => plain.toConnectData('orders', key),
      () => plain.toConnectHeader('orders', 'key', key),
      () => typed.toConnectData('orders', envelope),
      () => parseConnectJson(key),
    ]) {
      assert.throws(read, (error) => error instanceof ConnectDataError && error.cause instanceof TypeError);
    }
  }
  const padded = Buffer.concat([Buffer.of(255), Buffer.from('{"id":"�東京😀"}'), Buffer.of(255)]);
  const bytes = padded.subarray(1, -1);
  assert.deepEqual(plain.toConnectData('orders', bytes).value, { id: '�東京😀' });
  assert.equal(parseConnectJson(bytes).id, '�東京😀');
  assert.throws(() => parseConnectJson(Buffer.from('\uFEFF{}')), ConnectDataError);
  assert.throws(() => plain.toConnectData('orders', Buffer.from('{')), ConnectDataError);
});

test('schemas without parameters have no parameters member', () => {
  for (const text of [
    '{"schema":{"type":"string","optional":false},"payload":"x"}',
    '{"schema":{"type":"string","optional":false,"name":"n","version":3,"doc":"d","parameters":{"b":"1","a":"2"}},"payload":"x"}',
    '{"schema":{"type":"array","items":{"type":"int32","optional":true},"optional":false},"payload":[1,null,3]}',
    '{"schema":{"type":"struct","fields":[{"type":"int32","optional":false,"field":"a"},{"type":"map","keys":{"type":"string","optional":false},"values":{"type":"int64","optional":false},"optional":true,"field":"m"}],"optional":false,"name":"s.V"},"payload":{"a":1,"m":{"k":9007199254740993}}}',
  ]) assert.equal(roundTrip(text), text);
  assert.equal('parameters' in new JsonConverter().asJsonSchema(Schema.STRING_SCHEMA), false);
});

test('floating point payloads use Java number text', () => {
  const doubles = [
    [1, '1.0'], [-0, '-0.0'], [100, '100.0'], [0.001, '0.001'], [0.0001, '1.0E-4'], [9999999, '9999999.0'],
    [1e7, '1.0E7'], [12345678.9, '1.23456789E7'], [1e21, '1.0E21'], [5e-324, '4.9E-324'], [2e23, '2.0E23'],
    [-1.7976931348623157e308, '-1.7976931348623157E308'], [NaN, '"NaN"'], [-Infinity, '"-Infinity"'],
  ];
  for (const [value, text] of doubles) assert.equal(payload(Schema.FLOAT64_SCHEMA, value), text);
  const floats = [
    [1, '1.0'], [Math.fround(3.14), '3.14'], [Math.fround(0.1), '0.1'], [16777216, '1.6777216E7'],
    [2417552.25, '2417552.2'], [Math.fround(1.4e-45), '1.4E-45'], [Math.fround(3.4028235e38), '3.4028235E38'],
  ];
  for (const [value, text] of floats) assert.equal(payload(Schema.FLOAT32_SCHEMA, value), text);
});

test('struct members keep schema order when their names look like array indexes', () => {
  const schema = SchemaBuilder.struct().field('b', Schema.STRING_SCHEMA).field('2', Schema.INT32_SCHEMA)
    .field('1', Schema.INT32_SCHEMA).build();
  const value = new Struct(schema).put('b', 'x').put('2', 2).put('1', 1);
  assert.equal(payload(schema, value), '{"b":"x","2":2,"1":1}');
});

test('strings are escaped like Jackson, so message keys hash to the same partition', () => {
  assert.equal(
    payload(Schema.STRING_SCHEMA, 'é\u0001\u001f\u007f\u2028"\\/\b\f\n\r\t😀\u000b\\u001f'),
    '"é\\u0001\\u001F\u007f\u2028\\"\\\\/\\b\\f\\n\\r\\t\\uD83D\\uDE00\\u000B\\\\u001f"',
  );
  assert.equal(stringifyConnectJson({ a: '😀', b: 1n }), '{"a":"😀","b":1}');
});

test('decimals use BigDecimal text and accept numbers with either decimal format', () => {
  const schema = (scale) => `{"type":"bytes","optional":false,"name":"org.apache.kafka.connect.data.Decimal","version":1,"parameters":{"scale":"${scale}"}}`;
  const numeric = { 'decimal.format': 'NUMERIC' };
  for (const [scale, base64, text] of [
    [2, 'AJw=', '1.56'], [2, '/w==', '-0.01'], [8, 'AQ==', '1E-8'], [10, 'AA==', '0E-10'], [-2, 'AQ==', '1E+2'],
    [6, 'AQ==', '0.000001'], [0, 'B1vNFQ==', '123456789'], [9, 'e0c=', '0.000031559'],
  ]) {
    assert.equal(
      roundTrip(`{"schema":${schema(scale)},"payload":"${base64}"}`, numeric),
      `{"schema":${schema(scale)},"payload":${text}}`,
    );
  }
  assert.equal(roundTrip(`{"schema":${schema(2)},"payload":1.56}`), `{"schema":${schema(2)},"payload":"AJw="}`);
});

test('nulls take the schema default unless replace.null.with.default is false', () => {
  const schema = '{"type":"struct","fields":[{"type":"int32","optional":false,"field":"a"},{"type":"int64","optional":false,"default":7,"field":"z"},{"type":"string","optional":true,"default":"d","field":"s"}],"optional":false}';
  assert.equal(
    roundTrip(`{"schema":${schema},"payload":{"a":1,"s":null}}`),
    `{"schema":${schema},"payload":{"a":1,"z":7,"s":"d"}}`,
  );
  assert.equal(
    roundTrip(`{"schema":${schema},"payload":{"a":1,"z":2,"s":null}}`, { 'replace.null.with.default': 'false' }),
    `{"schema":${schema},"payload":{"a":1,"z":2,"s":null}}`,
  );
});

test('schema members of an unexpected type are ignored', () => {
  assert.equal(
    roundTrip('{"schema":{"type":"string","optional":false,"name":null,"doc":null,"version":null,"parameters":null},"payload":"x"}'),
    '{"schema":{"type":"string","optional":false},"payload":"x"}',
  );
});

test('an empty message without schemas is null', () => {
  assert.equal(roundTrip('', { 'schemas.enable': 'false' }), null);
});

test('text that is not Base64 is rejected instead of becoming other bytes', () => {
  assert.throws(() => roundTrip('{"schema":{"type":"bytes","optional":false},"payload":"not base64!"}'), /Base64/);
});
