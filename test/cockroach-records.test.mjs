import assert from 'node:assert/strict';
import test from 'node:test';
import { stringifyJson } from '../dist/index.js';
import { buildCockroachTableSchemas, createCockroachSourceRecords, parseCockroachChangefeedJson } from '../dist/cockroachdb/index.js';

function convert(typeName, json) {
  const schemas = buildCockroachTableSchemas({
    database: 'app', schema: 'public', table: 'values', primaryKey: ['id'],
    columns: [{ name: 'id', typeName: 'bigint', nullable: false }, { name: 'value', typeName, nullable: true }],
  });
  const value = parseCockroachChangefeedJson(`{"op": "c", "after": {"id": 1, "value": ${json}}}`);
  const [record] = createCockroachSourceRecords(schemas, '{"id": 1}', value, {
    sourcePartition: { server: 'server' }, sourceOffset: {}, topicPrefix: 'server', resolvedTimestamp: null, tombstonesOnDelete: true,
  });
  return { value: record.value.get('after').get('value'), schema: record.value.get('after').schema.field('value').schema };
}

test('CockroachDB column values keep every digit and their special values', () => {
  const cases = [
    ['bigint', '9007199254740993', 9007199254740993n],
    ['bigint', '-9223372036854775808', -9223372036854775808n],
    ['numeric', '1.50', '1.50'],
    ['numeric', '-0.0000000000000000000000000001', '-0.0000000000000000000000000001'],
    ['numeric', '123456789012345678901234567890.12345', '123456789012345678901234567890.12345'],
    ['numeric', '1.2E+5', '120000'],
    ['numeric', '"NaN"', 'NaN'],
    ['numeric', '"-Infinity"', '-Infinity'],
    ['double precision', '"Infinity"', Infinity],
    ['double precision', '"-Inf"', -Infinity],
    ['double precision', '"NaN"', NaN],
    ['double precision', '1.5e300', 1.5e300],
    ['bytea', '"\\\\x00ff10"', Buffer.from([0, 255, 16])],
    ['date', '"2024-02-29"', 19_782],
    ['date', '"0001-01-01"', -719_162],
    ['date', '"0044-03-15 BC"', -735_160],
    ['date', '"12024-02-29"', 3_672_207],
    ['date', '"infinity"', null],
    ['date', '"-infinity"', -2_147_472_691],
    ['time without time zone', '"24:00:00"', 86_400_000_000n],
    ['timestamp without time zone', '"2024-02-29T12:34:56.123456"', 1_709_210_096_123_456n],
    ['timestamp without time zone', '"1969-12-31T23:59:59.999999"', -1n],
    ['timestamp without time zone', '"0044-03-15 12:00:00 BC"', -63_517_780_800_000_000n],
    ['timestamp without time zone', '"12024-02-29T00:00:00"', 317_278_684_800_000_000n],
    ['timestamp without time zone', '"infinity"', 9223372036854775807n],
    ['timestamp without time zone', '"-infinity"', -9223372036854775808n],
    ['timestamp without time zone', '"294276-12-31T23:59:59.999999"', null],
    ['timestamp with time zone', '"2024-02-29T12:34:56.123456Z"', '2024-02-29T12:34:56.123456Z'],
    ['timestamp with time zone', '"0044-03-15 12:00:00+00 BC"', '-0043-03-15T12:00:00+00:00'],
    ['timestamp with time zone', '"infinity"', 'infinity'],
    ['time with time zone', '"14:36:34.873+02:00:00"', '14:36:34.873+02:00'],
    ['time with time zone', '"14:36:34-05:30"', '14:36:34-05:30'],
    ['time with time zone', '"14:36:34-07:52:58"', '14:36:34-07:52:58'],
    ['jsonb', '"pending"', '"pending"'],
    ['jsonb', '{"a": [1.10, 9007199254740993]}', '{"a":[1.10,9007199254740993]}'],
    ['jsonb', '5', '5'],
    ['ARRAY[]', '["a", null, "b,c"]', '["a",null,"b,c"]'],
    ['ARRAY[]', '[9007199254740993]', '[9007199254740993]'],
    ['uuid', '"123e4567-e89b-12d3-a456-426614174000"', '123e4567-e89b-12d3-a456-426614174000'],
    ['interval', '"1 year 2 mons 3 days 04:05:06"', '1 year 2 mons 3 days 04:05:06'],
    ['USER-DEFINED', '{"type": "Point", "coordinates": [1.5, 2]}', '{"type":"Point","coordinates":[1.5,2]}'],
    ['oid', '26', '26'],
    ['vector', '"[1,2.5,-3]"', [1, 2.5, -3]],
  ];
  for (const [type, json, expected] of cases) assert.deepEqual(convert(type, json).value, expected, `${type} ${json}`);
  assert.equal(convert('jsonb', '1').schema.name, 'io.debezium.data.Json');
  assert.equal(convert('vector', '[1]').schema.name, 'io.debezium.data.DoubleVector');
  assert.throws(() => convert('date', '"soon"'), /Invalid CockroachDB date/);
});

test('CockroachDB keys keep a primary key column that is called payload', () => {
  const schemas = buildCockroachTableSchemas({
    database: 'app', schema: 'public', table: 'messages', primaryKey: ['payload', 'part'],
    columns: [{ name: 'payload', typeName: 'text', nullable: false }, { name: 'part', typeName: 'bigint', nullable: false }],
  });
  const context = {
    sourcePartition: {}, sourceOffset: {}, topicPrefix: 'server', resolvedTimestamp: null, tombstonesOnDelete: true,
  };
  const value = parseCockroachChangefeedJson('{"op": "c", "after": {"payload": "a", "part": 2}}');
  for (const key of [
    '{"payload": "a", "part": 2}',
    '{"payload": {"payload": "a", "part": 2}, "schema": {"type": "struct"}}',
  ]) {
    const [record] = createCockroachSourceRecords(schemas, key, value, context);
    assert.equal(stringifyJson([record.key.get('payload'), record.key.get('part')]), '["a",2]');
  }
});
