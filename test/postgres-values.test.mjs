import assert from 'node:assert/strict';
import test from 'node:test';
import { Schema } from '../dist/connect/data.js';
import { normalizePostgresOptions } from '../dist/postgres/config.js';
import { PostgresConnectRecordBuilder } from '../dist/postgres/connect-record.js';
import { postgresLiteral } from '../dist/postgres/default-value.js';
import { createPostgresTextParser, EMPTY_POSTGRES_TYPE_MAPPINGS, markUnchangedToastColumns } from '../dist/postgres/pgoutput.js';
import { PgoutputRecordBuilder } from '../dist/postgres/records.js';
import { temporalConversion } from '../dist/relational/temporal-precision.js';

const UNAVAILABLE = '__debezium_unavailable_value';
const mappings = {
  ...EMPTY_POSTGRES_TYPE_MAPPINGS,
  domainBaseTypeOids: new Map([[50001, 23], [50002, 1700], [50003, 50002]]),
  domainTypeModifiers: new Map([[50001, -1], [50002, ((10 << 16) | 2) + 4], [50003, -1]]),
  arrayElementTypeOids: new Map([[1009, 25], [1007, 23], [50011, 50010], [2951, 2950]]),
  enumTypeOids: new Set([50010]),
  enumLabels: new Map([[50010, ['sad', "it's happy"]]]),
  hstoreTypeOids: new Set([50020]),
  pgVectorTypeOids: new Map([[50030, 'vector'], [50031, 'halfvec'], [50032, 'sparsevec']]),
};

function connector(overrides = {}) {
  const options = normalizePostgresOptions({
    connection: { host: 'localhost', database: 'app', user: 'app' }, topicPrefix: 'app', slotName: 'slot',
    publicationName: 'publication', outputPath: '/tmp/unused', offsetPath: '/tmp/unused-offset', ...overrides,
  });
  return { options, raw: new PgoutputRecordBuilder(options, null, new Map([['["s","t"]', ['id']]]), mappings), connect: new PostgresConnectRecordBuilder(options) };
}

/** Runs one change through the same steps as the connector, from column definitions to a Connect struct. */
function convert(columns, change, { details = {}, ...overrides } = {}) {
  const { options, raw, connect } = connector(overrides);
  const relation = {
    tag: 'relation', relationOid: 1, schema: 's', name: 't', replicaIdentity: 'default', keyColumns: ['id'],
    columns: Object.entries({ id: 23, ...columns }).map(([name, type]) => ({
      name, flags: 0, typeOid: Array.isArray(type) ? type[0] : type, typeMod: Array.isArray(type) ? type[1] : -1,
      typeSchema: null, typeName: null, parser: (value) => value,
    })),
  };
  raw.describeRelation(relation, { typeMappings: mappings, columns: new Map(Object.entries(details)) });
  const parse = (row) => {
    if (row == null) return null;
    const result = Object.create(null), unchanged = [];
    for (const { name, typeOid, typeMod } of relation.columns) {
      if (!Object.hasOwn(row, name)) continue;
      if (row[name] === undefined) unchanged.push(name);
      result[name] = row[name] === undefined ? UNAVAILABLE
        : row[name] === null ? null : createPostgresTextParser(typeOid, typeMod, mappings, options)(row[name]);
    }
    markUnchangedToastColumns(result, unchanged);
    return result;
  };
  raw.process('0/10', { tag: 'begin', commitLsn: '0/20', commitTime: 0n, xid: 7 });
  raw.process('0/11', { tag: change.tag ?? 'insert', relation, key: parse(change.key), old: parse(change.old), new: parse(change.new) });
  const { records } = raw.process('0/20', { tag: 'commit', flags: 0, commitLsn: '0/20', commitEndLsn: '0/21', commitTime: 0n });
  return connect.build(records[0], {}, null, []);
}

const field = (record, name) => record.valueSchema.field('after').schema.field(name).schema;
const required = (defaultValue) => ({
  nativeType: 0, nativeTypeModifier: -1, optional: false,
  hasDefaultValue: defaultValue !== undefined, ...(defaultValue === undefined ? {} : { defaultValue }),
});

test('streams PostgreSQL domains as their base type', () => {
  const record = convert({ whole: 50001, amount: 50002, nested: 50003 }, { new: { id: '1', whole: '5', amount: '1.5', nested: '-2.25' } });
  assert.equal(field(record, 'whole').type, 'int32');
  assert.equal(record.value.get('after').get('whole'), 5);
  for (const name of ['amount', 'nested']) {
    assert.equal(field(record, name).name, 'org.apache.kafka.connect.data.Decimal');
    assert.equal(field(record, name).version, 1);
    assert.deepEqual({ ...field(record, name).parameters }, { scale: '2', 'connect.decimal.precision': '10' });
  }
  assert.deepEqual([...record.value.get('after').get('amount')], [0, 150]);
  assert.deepEqual([...record.value.get('after').get('nested')], [255, 31]);
});

test('represents unchanged TOAST values in the type of their column', () => {
  const columns = { data: 17, name: 25, tags: 1009, numbers: 1007, ids: 2951, attributes: 50020, amount: 1700 };
  const row = { id: '1', data: undefined, name: undefined, tags: undefined, numbers: undefined, ids: undefined, attributes: undefined, amount: undefined };
  const after = convert(columns, { tag: 'update', new: row }).value.get('after');
  assert.equal(Buffer.from(after.get('data')).toString(), UNAVAILABLE);
  assert.equal(after.get('name'), UNAVAILABLE);
  assert.deepEqual(after.get('tags'), [UNAVAILABLE]);
  assert.deepEqual(after.get('numbers'), [...Buffer.from(UNAVAILABLE)]);
  assert.deepEqual(after.get('ids'), ['b68a35a7-17ad-35b3-af2a-ae46edb4545a']);
  assert.deepEqual(JSON.parse(after.get('attributes')), { [UNAVAILABLE]: UNAVAILABLE });
  assert.equal(after.get('amount'), null);

  const strict = convert({ amount: 1700 }, { tag: 'update', new: { id: '1', amount: undefined } }, { details: { amount: required() } });
  assert.equal(strict.value.get('after').get('amount'), null, 'an unknown number must not turn into a real one');
  const filtered = convert({ data: 17, other: 23 }, { tag: 'update', new: { id: '1', data: undefined, other: '1' } }, { columnExcludeList: ['s\\.t\\.other'] });
  assert.equal(Buffer.from(filtered.value.get('after').get('data')).toString(), UNAVAILABLE);
});

test('describes enum and pgvector columns like Debezium', () => {
  const record = convert(
    { mood: 50010, moods: 50011, v: 50030, h: 50031, s: 50032 },
    { new: { id: '1', mood: 'sad', moods: '{sad}', v: '[1,2.5]', h: '[1,2]', s: '{1:1.5,3:2}/5' } },
  );
  for (const schema of [field(record, 'mood'), field(record, 'moods').valueSchema]) {
    assert.equal(schema.name, 'io.debezium.data.Enum');
    assert.equal(schema.parameters.allowed, "sad,it's happy");
  }
  assert.equal(field(record, 'v').name, 'io.debezium.data.DoubleVector');
  assert.equal(field(record, 'h').name, 'io.debezium.data.FloatVector');
  const after = record.value.get('after');
  assert.deepEqual(after.get('v'), [1, 2.5]);
  assert.equal(after.get('s').get('dimensions'), 5);
  assert.deepEqual([...after.get('s').get('vector')], [[1, 1.5], [3, 2]]);
});

test('publishes NOT NULL columns as required, with their defaults', () => {
  const details = { id: required(), name: required('none'), count: required(7), note: { ...required(), optional: true } };
  const record = convert({ name: 25, count: 23, note: 25 }, { new: { id: '1', name: 'a', count: '2', note: null } }, { details });
  assert.equal(field(record, 'name').optional, false);
  assert.equal(field(record, 'name').defaultValue, 'none');
  assert.equal(field(record, 'count').defaultValue, 7);
  assert.equal(field(record, 'note').optional, true);

  const deleted = convert({ name: 25, count: 23, note: 25 }, { tag: 'delete', key: { id: '1' } }, { details });
  const before = deleted.value.get('before');
  assert.deepEqual(['id', 'name', 'count', 'note'].map((name) => before.get(name)), [1, 'none', 7, null]);

  const old = convert({ name: 25, count: 23, note: 25 }, { new: { id: '1', name: null, count: '2', note: null } }, { details });
  assert.equal(old.value.get('after').get('name'), null, 'WAL written before SET NOT NULL can still hold nulls');
  assert.equal(field(old, 'name').optional, true);
});

test('keeps streaming values that have no exact Connect form', () => {
  const record = convert(
    { free: 1700, scaled: [1700, ((10 << 16) | 2) + 4], long: 1186, longAgo: 1186, ends: 1114, starts: 1114, day: [1114, 0], time: 1266 },
    { new: { id: '1', free: 'NaN', scaled: 'NaN', long: '178000000 years', longAgo: '-178000000 years', ends: 'infinity', starts: '-infinity', day: 'infinity', time: '01:02:03.120+00' } },
    { details: { scaled: required() } },
  );
  const after = record.value.get('after');
  assert.equal(after.get('free'), null);
  assert.equal(after.get('scaled'), null);
  assert.equal(after.get('long'), 9223372036854775807n);
  assert.equal(after.get('longAgo'), -9223372036854775808n);
  assert.equal(after.get('ends'), 9223372036854775807n);
  assert.equal(after.get('starts'), -9223372036854775808n);
  assert.equal(after.get('day'), 9223372036825200000n);
  assert.equal(after.get('time'), '01:02:03.12Z');
  const double = convert({ free: 1700 }, { new: { id: '1', free: 'NaN' } }, { decimalHandlingMode: 'double' });
  assert.ok(Number.isNaN(double.value.get('after').get('free')));
});

test('reads literals out of PostgreSQL default expressions', () => {
  const literals = {
    '42': '42', "'-5'::integer": '-5', "'x''y'::text": "x'y", 'true': 't', "('-1.5'::numeric)::double precision": '-1.5',
    "'2020-01-02 03:04:05'::timestamp(3) without time zone": '2020-01-02 03:04:05', "'101'::\"bit\"": '101',
    "'b'::s.mood": 'b', "'b'::\"S x\".\"my \"\"mood\"": 'b', "'a'::character varying(9)": 'a', "'a)'::text": 'a)',
    'NULL::character varying': null, 'now()': undefined, "nextval('s.a_seq'::regclass)": undefined,
    "('x'::text || 'y'::text)": undefined, '(1 + 1)': undefined, "ARRAY['a'::text]": undefined,
  };
  for (const [expression, expected] of Object.entries(literals)) assert.equal(postgresLiteral(expression), expected, expression);
});

test('a timestamp that nanoseconds cannot hold is null, or the nearest value in a required column', () => {
  const field = (optional) => temporalConversion(Schema.primitive('int64', { name: 'io.debezium.time.MicroTimestamp', version: 1, optional }), 'nanoseconds');
  const year0001 = -62_135_596_800_000_000n;
  assert.equal(field(true).convert(year0001), null);
  assert.equal(field(false).convert(year0001, true), -(1n << 63n));
  assert.equal(field(true).convert(1_609_556_645_123_456n), 1_609_556_645_123_456_000n);
  // PostgreSQL's infinity keeps its meaning as the largest value.
  assert.equal(field(true).convert(9_223_372_036_825_200_000n), (1n << 63n) - 1n);
});

test('names the schemas of XML and full-text columns like Debezium', () => {
  const record = convert({ page: 142, words: 3614 }, { new: { id: '1', page: '<a/>', words: "'cat':2" } });
  assert.deepEqual([field(record, 'page').name, field(record, 'words').name], ['io.debezium.data.Xml', 'io.debezium.data.Tsvector']);
  assert.deepEqual([record.value.get('after').get('page'), record.value.get('after').get('words')], ['<a/>', "'cat':2"]);
});
