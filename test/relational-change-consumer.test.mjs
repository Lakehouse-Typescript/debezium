import assert from 'node:assert/strict';
import test from 'node:test';
import { Schema, SourceRecord, Struct, relationalChangeConsumer } from '../dist/index.js';
import { markUnchangedToastColumns } from '../dist/postgres/pgoutput.js';

const topic = 'warehouse.orders';
const record = (value, position = 1, name = topic) => new SourceRecord({
  topic: name, sourcePartition: { server: 'warehouse' }, sourceOffset: { position }, value,
});

function tracker() {
  const calls = [];
  return { calls, markProcessed(r) { calls.push(r); }, markBatchFinished() { calls.push('finished'); } };
}

test('delivers ordered row images once per batch and acknowledges after the write', async () => {
  const before = { id: 9007199254740993n, label: null };
  const after = { label: 'paid', id: before.id };
  const records = [
    record({ schema: 'v1' }, 0, 'warehouse'),
    record({ op: 'r', after: before }),
    record({ op: 'u', before, after }, 2),
    record({ op: 'd', before: after }, 3),
    record(null, 3),
    record({ op: 'c', after }, 3),
  ];
  const tracker1 = tracker();
  const written = Promise.withResolvers();
  let calls = 0;
  const consumer = relationalChangeConsumer({
    topic,
    async write(changes) {
      calls++;
      assert.deepEqual(changes.map(({ kind, row, record }) => [kind, row, record.sourceOffset.position]), [
        ['INSERT', before, 1], ['UPDATE_BEFORE', before, 2], ['UPDATE_AFTER', after, 2],
        ['DELETE', after, 3], ['INSERT', after, 3],
      ]);
      assert.equal(changes[1].record, changes[2].record);
      await written.promise;
    },
  });
  const pending = consumer.handleBatch(records, tracker1);
  assert.deepEqual(tracker1.calls, []);
  written.resolve();
  await pending;
  assert.deepEqual(tracker1.calls, [...records, 'finished']);
  const empty = tracker();
  await consumer.handleBatch([records[0], records[4]], empty);
  assert.equal(calls, 1);
  assert.deepEqual(empty.calls, [records[0], records[4], 'finished']);
});

test('a failed write retains the whole batch for retry, including tombstones', async () => {
  const records = [record(null), record({ op: 'c', after: { id: 3 } })];
  const commits = tracker();
  let attempt = 0;
  const consumer = relationalChangeConsumer({ topic, async write() {
    if (++attempt === 1) throw new Error('delivery failed');
  } });
  await assert.rejects(consumer.handleBatch(records, commits), /delivery failed/);
  assert.deepEqual(commits.calls, []);
  await consumer.handleBatch(records, commits);
  assert.deepEqual(commits.calls, [...records, 'finished']);
});

test('copies selected Connect values and preserves nullable, nested, binary and 64-bit fields', async () => {
  const rowSchema = Schema.struct([
    { name: 'id', schema: Schema.INT64_SCHEMA },
    { name: 'bytes', schema: Schema.BYTES_SCHEMA },
  ]);
  const bytes = Buffer.from([1, 2, 3]);
  const row = new Struct(rowSchema).put('id', 9007199254740993n).put('bytes', bytes);
  const envelope = new Struct(Schema.struct([
    { name: 'after', schema: rowSchema }, { name: 'op', schema: Schema.STRING_SCHEMA },
  ])).put('op', 'r').put('after', row);
  const columns = ['bytes', 'id'];
  const consumer = relationalChangeConsumer({ topic, columns, write([change]) {
    assert.deepEqual(Object.keys(change.row), ['bytes', 'id']);
    assert.equal(change.row.id, 9007199254740993n);
    change.row.bytes.fill(0);
  } });
  columns.reverse();
  await consumer.handleBatch([record(envelope)], tracker());
  assert.deepEqual([...bytes], [1, 2, 3]);
  await relationalChangeConsumer({ topic, write([change]) {
    assert.deepEqual(change.row.nested, [{ id: 9007199254740993n, bytes: Uint8Array.of(1, 2, 3) }, null]);
  } }).handleBatch([record({ op: 'c', after: { nested: [row, null] } })], tracker());
});

test('validates the complete batch before delivery and catches unavailable row images', async () => {
  const toast = { id: 4, label: 'placeholder' };
  markUnchangedToastColumns(toast, ['label']);
  const valid = record({ op: 'c', after: { id: 1, label: null } });
  for (const [event, columns] of [
    [{ op: 't' }], [{ op: 'u', before: null, after: { id: 1 } }],
    [{ op: 'u', before: { id: 1 }, after: { id: 1, label: 1 } }],
    [{ op: 'u', before: { id: 1 }, after: { key: 1 } }],
    [{ op: 'd', before: {} }], [{ op: 'd', before: { id: 1 } }, ['id', 'label']],
    [{ op: 'r', after: toast }], [{ op: 'c', after: [] }], ['json'],
  ]) {
    const commits = tracker();
    let called = false;
    const consumer = relationalChangeConsumer({ topic, columns, write() { called = true; } });
    await assert.rejects(consumer.handleBatch([valid, record(event)], commits), /image|envelope/);
    assert.equal(called, false);
    assert.deepEqual(commits.calls, []);
  }
  await relationalChangeConsumer({ topic, columns: ['id'], write([change]) {
    assert.deepEqual(change.row, { id: 4 });
  } }).handleBatch([record({ op: 'c', after: toast })], tracker());
  for (const columns of [[], ['id', 'id'], [5], 'id']) {
    assert.throws(() => relationalChangeConsumer({ topic, columns, write() {} }), /column/);
  }
});
