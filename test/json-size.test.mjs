import assert from 'node:assert/strict';
import test from 'node:test';
import { stringifyJson } from '../dist/core/sink.js';
import { jsonByteLength } from '../dist/core/json-size.js';
import { normalizePostgresOptions } from '../dist/postgres/config.js';
import { PgoutputRecordBuilder } from '../dist/postgres/records.js';

test('JSON byte counts match serialization for plain and special values', () => {
  const values = [null, undefined, NaN, Infinity, -Infinity, -0, 1e-7, 1e21, 12345678901234567890n,
    '', 'plain', 'é漢字😀', '\u0000\n\t"\\', '\ud800', '\udfff',
    [1, undefined, 2n], new Date('2024-01-01T00:00:00Z'), Buffer.from([0, 255]),
    new Map([['a', 1n]]), new Map([[1, 'x']]),
    Object.fromEntries([['__proto__', 'value'], ['toJSON', 'text'], ['0', undefined]]),
    { nested: { value: null }, absent: undefined },
  ];
  for (const value of values) assert.equal(jsonByteLength(value), Buffer.byteLength(stringifyJson(value)));

  let state = 0x632be59b;
  function random() {
    state ^= state << 13;
    state ^= state >>> 17;
    state ^= state << 5;
    return state >>> 0;
  }
  const keys = ['a', 'x\n', 'é', '😀', '\ud800', '__proto__', 'toJSON', '0', 'a"'];
  function value(depth) {
    const choices = [null, undefined, false, true, random() / 7, BigInt(random()) - 5000000000n,
      keys[random() % keys.length]];
    if (depth === 0 || random() % 3 === 0) return choices[random() % choices.length];
    const result = Object.create(null);
    for (let i = 0, count = random() % 5; i < count; i++) result[keys[random() % keys.length]] = value(depth - 1);
    return result;
  }
  for (let i = 0; i < 10000; i++) {
    const sample = value(4);
    assert.equal(jsonByteLength(sample), Buffer.byteLength(stringifyJson(sample)));
  }
});

test('custom objects use the serializer once and preserve its errors', () => {
  let reads = 0;
  const value = { get field() { reads++; return 'é'; } };
  assert.equal(jsonByteLength(value), Buffer.byteLength('{"field":"é"}'));
  assert.equal(reads, 1);
  const proxy = new Proxy({ field: 1 }, {});
  assert.equal(jsonByteLength(proxy), Buffer.byteLength(stringifyJson(proxy)));
  const circular = {};
  circular.self = circular;
  assert.throws(() => jsonByteLength(circular), { name: 'SinkError' });
});

test('PostgreSQL transaction limits use the serialized record byte count', () => {
  const relation = {
    tag: 'relation', relationOid: 1, schema: 'public', name: 'items', replicaIdentity: 'default',
    keyColumns: ['id'], columns: [
      { name: 'id', typeOid: 23, typeMod: -1, flags: 1 },
      { name: 'value', typeOid: 25, typeMod: -1, flags: 0 },
    ],
  };
  function capture(maxTransactionBytes) {
    const options = normalizePostgresOptions({
      connection: { database: 'app' }, slotName: 'slot', publicationName: 'publication', topicPrefix: 'app',
      maxTransactionBytes,
    });
    const builder = new PgoutputRecordBuilder(options, null);
    builder.process('0/1', { tag: 'begin', xid: 1, commitLsn: '0/1', commitTime: 0n });
    builder.process('0/2', { tag: 'insert', relation, new: { id: 1, value: 'é\n😀' } });
    return builder.process('0/3', { tag: 'commit', flags: 0, commitLsn: '0/3', commitEndLsn: '0/4', commitTime: 0n });
  }
  const batch = capture(100000);
  const record = batch.records[0];
  const bytes = Buffer.byteLength(stringifyJson({ topic: record.topic, key: record.key, value: record.value })) + 1;
  assert.equal(batch.bufferedBytes, bytes);
  assert.equal(capture(bytes).bufferedBytes, bytes);
  assert.throws(() => capture(bytes - 1), /exceeded maxTransactionBytes/);
});
