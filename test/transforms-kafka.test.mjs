import assert from 'node:assert/strict';
import test from 'node:test';
import {
  CastValue, FlattenValue, InsertHeader, MaskFieldValue, RegexRouter, ReplaceFieldValue, Schema, SetSchemaMetadataValue,
  SourceRecord, Struct, TimestampConverterValue, TimestampRouter,
} from '../dist/index.js';

const optional = (type, options = {}) => Schema.primitive(type, { optional: true, ...options });
const logical = (type, name, parameters = {}) => optional(type, { name: `org.apache.kafka.connect.data.${name}`, version: 1, parameters });
const struct = (fields, options) => Schema.struct(Object.entries(fields).map(([name, schema]) => ({ name, schema })), options);
const fill = (schema, values) => Object.entries(values).reduce((result, [name, value]) => result.put(name, value), new Struct(schema));
const record = (valueSchema, value, options = {}) => new SourceRecord({
  sourcePartition: {}, sourceOffset: {}, topic: 'topic', valueSchema, value, ...options,
});
const castField = (schema, value, target) => new CastValue({ spec: `v:${target}` })
  .apply(record(struct({ v: schema }), fill(struct({ v: schema }), { v: value }))).value.get('v');

test('RegexRouter matches the whole topic like Java, also when a shorter alternative comes first', () => {
  const route = (regex, topic) => new RegexRouter({ regex, replacement: 'routed-$1' })
    .apply(record(null, 'x', { topic })).topic;
  assert.equal(route('(orders|orders-eu)', 'orders-eu'), 'routed-orders-eu');
  assert.equal(route('(ab+?)', 'abbb'), 'routed-abbb');
  assert.equal(route('(?i)(orders)', 'ORDERS'), 'routed-ORDERS');
  assert.equal(route('(orders)', 'orders-eu'), 'orders-eu');
});

test('TimestampRouter uses one topic per day by default', () => {
  assert.equal(new TimestampRouter().apply(record(null, 'x', { timestamp: 1_700_000_000_123 })).topic, 'topic-20231114');
});

test('MaskField applies the replacement and keeps null', () => {
  const schema = struct({ s: optional('string'), i: optional('int32'), l: optional('int64'), n: optional('string'), b: optional('bytes') });
  const mask = (config, values) => new MaskFieldValue(config).apply(record(schema, fill(schema, values))).value;
  const masked = mask({ fields: 's,i,l,n,missing', replacement: '42' }, { s: 'secret', i: 7, l: 8n, n: null });
  assert.deepEqual(['s', 'i', 'l', 'n'].map((name) => masked.get(name)), ['42', 42, 42n, null]);
  assert.equal(mask({ fields: 'n' }, { n: null }).get('n'), null);
  assert.throws(() => mask({ fields: 'b', replacement: 'x' }, { b: Buffer.from('a') }), /custom replacement/);
  assert.throws(() => mask({ fields: 'i', replacement: 'x' }, { i: 1 }), /to a number/);
  assert.throws(() => new MaskFieldValue({ fields: 's', replacement: '' }), /replacement/);
  assert.deepEqual(new MaskFieldValue({ fields: 's', replacement: '***' }).apply(record(null, { s: 'secret', o: 1 })).value.s, '***');
});

test('MaskField writes a valid zero for Decimal', () => {
  const schema = struct({ amount: logical('bytes', 'Decimal', { scale: '2' }) });
  const masked = new MaskFieldValue({ fields: 'amount' }).apply(record(schema, fill(schema, { amount: Buffer.from([1, 2]) })));
  assert.deepEqual([...masked.value.get('amount')], [0]);
});

test('Cast converts logical types by their meaning', () => {
  const decimal = logical('bytes', 'Decimal', { scale: '2' });
  const encoded = Buffer.from([0xfb, 0x2e]); // -12.34
  assert.equal(castField(decimal, encoded, 'string'), '-12.34');
  assert.equal(castField(decimal, encoded, 'float64'), -12.34);
  assert.equal(castField(decimal, encoded, 'int32'), -12);
  assert.equal(castField(logical('int32', 'Date'), 19_000, 'string'), '2022-01-08');
  assert.equal(castField(logical('int32', 'Time'), 3_723_004, 'string'), '01:02:03.004Z');
  assert.equal(castField(logical('int64', 'Timestamp'), 1_700_000_000_123n, 'string'), '2023-11-14T22:13:20.123Z');
  assert.equal(castField(optional('bytes'), Buffer.from([0xff, 0x00]), 'string'), '/wA=');
});

test('Cast converts booleans and numbers like Java', () => {
  assert.equal(castField(optional('boolean'), true, 'int32'), 1);
  assert.equal(castField(optional('int32'), 5, 'boolean'), true);
  assert.equal(castField(optional('int64'), -3n, 'boolean'), true);
  assert.equal(castField(optional('float64'), 1, 'string'), '1.0');
  assert.equal(castField(optional('float64'), 1e21, 'string'), '1.0E21');
  assert.equal(castField(optional('float32'), Math.fround(0.1), 'string'), '0.1');
  assert.equal(castField(optional('string'), 'NaN', 'float64'), Number.NaN);
  assert.throws(() => castField(optional('string'), '0x10', 'float64'), /Cannot cast/);
  assert.throws(() => castField(Schema.array(Schema.INT32_SCHEMA), [1], 'string'), /array/);
});

test('Cast keeps field defaults and ignores configured fields that a record does not have', () => {
  const schema = struct({ v: optional('int32', { defaultValue: 7 }) });
  const result = new CastValue({ spec: 'v:string,other:int32' }).apply(record(schema, fill(schema, { v: 1 })));
  assert.equal(result.value.get('v'), '1');
  assert.equal(result.valueSchema.field('v').schema.defaultValue, '7');
});

test('ReplaceField applies include and exclude together', () => {
  const schema = struct({ a: optional('int32'), b: optional('int32'), c: optional('int32') });
  const result = new ReplaceFieldValue({ include: 'a,b', exclude: 'b' }).apply(record(schema, fill(schema, { a: 1, b: 2, c: 3 })));
  assert.deepEqual(result.valueSchema.fields.map((field) => field.name), ['a']);
});

test('SetSchemaMetadata renames the schema of a null value', () => {
  const schema = struct({ a: optional('int32') }, { optional: true, name: 'old' });
  const result = new SetSchemaMetadataValue({ 'schema.name': 'new', 'schema.version': '2' }).apply(record(schema, null));
  assert.deepEqual([result.valueSchema.name, result.valueSchema.version, result.value], ['new', 2, null]);
});

test('InsertHeader infers the type of the literal', () => {
  const header = (literal) => {
    const [result] = new InsertHeader({ header: 'h', 'value.literal': literal }).apply(record(null, 'x')).headers;
    return [result.schema.type, result.value];
  };
  assert.deepEqual(header('5'), ['int8', 5]);
  assert.deepEqual(header('true'), ['boolean', true]);
  assert.deepEqual(header('text'), ['string', 'text']);
});

test('Flatten accepts an empty delimiter', () => {
  const inner = struct({ b: optional('int32') });
  const outer = struct({ a: inner });
  const result = new FlattenValue({ delimiter: '' }).apply(record(outer, fill(outer, { a: fill(inner, { b: 1 }) })));
  assert.equal(result.value.get('ab'), 1);
});

test('TimestampConverter parses and formats like SimpleDateFormat', () => {
  const convert = (config, value) => new TimestampConverterValue(config).apply(record(null, value)).value;
  const parse = (format, text) => Number(convert({ 'target.type': 'unix', format }, text));
  assert.equal(parse('yyyyMMddHHmmssSSS', '20240229010203123'), Date.UTC(2024, 1, 29, 1, 2, 3, 123));
  assert.equal(parse('yyyy-MM-dd', '2024-02-29T10:00:00Z'), Date.UTC(2024, 1, 29));
  const format = (pattern, instant) => convert({ 'target.type': 'string', format: pattern }, instant);
  // Java numbers weeks from Sunday, and week 1 contains January 1.
  assert.equal(format('YYYY-ww', Date.UTC(2024, 11, 29)), '2025-01');
  assert.equal(format('YYYY-ww', Date.UTC(2023, 0, 1)), '2023-01');
  assert.equal(format('W', Date.UTC(2024, 8, 8)), '2');
});
