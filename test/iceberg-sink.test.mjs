import assert from 'node:assert/strict';
import { mkdtemp, rename, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { defineSchema, optional, required } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import {
  DebeziumServer, EngineChangeEvent, IcebergServerSink, MemorySourceOffsetStore, SchemaBuilder,
  SourceRecord, SqliteSourceConnector, Struct,
} from '../dist/index.js';
import { markUnchangedToastColumns } from '../dist/postgres/pgoutput.js';
import { createBuiltInDebeziumServerSinkRegistry } from '../dist/server/index.js';

const topic = 'app.items';
async function fixture(t, composite = false) {
  const root = await mkdtemp(join(tmpdir(), 'dbz-iceberg-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const location = join(root, 'items');
  await LocalTable.create(location, defineSchema([
    ...(composite ? [required('tenant', 'string')] : []), required('id', 'long'), optional('name', 'string'),
  ]));
  const config = {
    'debezium.sink.type': 'iceberg', 'debezium.sink.iceberg.location': location,
    'debezium.sink.iceberg.topic': topic, 'debezium.sink.iceberg.keys': composite ? 'tenant, id' : 'id',
  };
  const open = () => LocalTable.open(location);
  return { root, location, config, open, async rows() {
    return (await Array.fromAsync((await open()).scan())).sort((a, b) => Number(a.id - b.id));
  }, async start() {
    const sink = createBuiltInDebeziumServerSinkRegistry().create('iceberg', config);
    assert.ok(sink instanceof IcebergServerSink);
    await sink.start();
    t.after(() => sink.close());
    return sink;
  } };
}

function event(lsn, op, row, overrides = {}) {
  return new SourceRecord({
    sourcePartition: { server: 'app' }, sourceOffset: { lsn }, topic,
    key: row.tenant === undefined ? { id: row.id } : { tenant: row.tenant, id: row.id },
    value: op === null ? null : { op, [op === 'd' ? 'before' : 'after']: row }, ...overrides,
  });
}

const checkpointKey = 'debezium.checkpoint.v1';

test('queued writes own nested values and acknowledge the original records after a schema change', async t => {
  const f = await fixture(t);
  const sink = await f.start();
  await (await f.open()).updateSchema(defineSchema([
    required('id', 'long'), optional('name', 'string'),
    optional('details', { type: 'struct', fields: [
      required('bytes', 'binary'), required('tags', { type: 'list', element: 'string' }),
      required('labels', { type: 'map', key: 'string', value: 'string' }),
    ] }),
  ], { schemaId: 1 }));
  const sourcePartition = { server: ['app'] };
  const details = { bytes: Buffer.from([1, 2]), tags: ['one'], labels: new Map([['a', 'first']]) };
  const first = event(1, 'c', { id: 1, name: 'submitted', details }, { sourcePartition });
  const second = event(2, 'c', { id: 2, name: 'queued', details: null }, { sourcePartition: { server: ['app'] } });
  const wrapped = new EngineChangeEvent(null, second, [], second);
  const acknowledged = [];
  const ack = record => acknowledged.push(record);
  const input = [first];
  const write = sink.writeBatch(input, ack);
  const queued = sink.writeBatch([wrapped], ack);
  input.length = 0;
  sourcePartition.server[0] = 'other';
  first.key.id = 8;
  first.value.after.name = 'changed';
  details.bytes.fill(9);
  details.tags.push('two');
  details.labels.clear();
  second.value.op = 'd';
  await Promise.all([write, queued]);
  assert.equal(acknowledged.length, 2);
  assert.equal(acknowledged[0], first);
  assert.equal(acknowledged[1], wrapped);
  assert.deepEqual(await f.rows(), [
    { id: 1n, name: 'submitted', details: {
      bytes: Uint8Array.of(1, 2), tags: ['one'], labels: new Map([['a', 'first']]),
    } },
    { id: 2n, name: 'queued', details: null },
  ]);
});

test('Connect structs keep their submitted values and PostgreSQL TOAST marks', async t => {
  const f = await fixture(t);
  const sink = await f.start();
  const schema = SchemaBuilder.struct().field('id', SchemaBuilder.int64()).field('name', SchemaBuilder.string()).build();
  const envelope = SchemaBuilder.struct().field('op', SchemaBuilder.string()).field('after', schema).build();
  const value = new Struct(schema).put('id', 1n).put('name', 'original');
  const update = new Struct(schema).put('id', 1n).put('name', 'placeholder');
  markUnchangedToastColumns(update, ['name']);
  const record = (lsn, op, after) => event(lsn, op, { id: 1n }, {
    valueSchema: envelope, value: new Struct(envelope).put('op', op).put('after', after),
  });
  const first = sink.writeBatch([record(1, 'c', value)]);
  const second = sink.writeBatch([record(2, 'u', update)]);
  value.put('name', 'later');
  update.put('id', 2n);
  markUnchangedToastColumns(update, []);
  await Promise.all([first, second]);
  assert.deepEqual(await f.rows(), [{ id: 1n, name: 'original' }]);
});

test('capture errors respect the write queue and older positions still skip unreadable rows', async t => {
  const f = await fixture(t);
  const sink = await f.start();
  const bad = { id: 1, get name() { throw new Error('unreadable row'); } };
  const first = sink.writeBatch([event(2, 'c', { id: 1, name: 'stored' })]);
  const skipped = sink.writeBatch([event(1, 'u', bad)]);
  const ack = () => assert.fail('unexpected acknowledgement');
  const failed = sink.writeBatch([event(3, 'u', bad)], ack);
  const queued = sink.writeBatch([event(4, 'd', { id: 1 })], ack);
  await Promise.all([first, skipped, assert.rejects(failed, /unreadable row/), assert.rejects(queued, /unreadable row/)]);
  assert.deepEqual(await f.rows(), [{ id: 1n, name: 'stored' }]);
  assert.equal(JSON.parse((await f.open()).metadata.properties[checkpointKey]).offset, '2');
  await assert.rejects(sink.writeBatch([]), /not running/);
});

test('a write submitted by a row getter waits for the enclosing batch', async t => {
  const f = await fixture(t);
  const sink = await f.start();
  const acknowledged = [];
  let second;
  const row = { id: 1, get name() {
    second = sink.writeBatch([event(2, 'u', { id: 1, name: 'second' })], () => acknowledged.push(2));
    return 'first';
  } };
  const first = sink.writeBatch([event(1, 'c', row)], () => acknowledged.push(1));
  await Promise.all([first, second]);
  assert.deepEqual(acknowledged, [1, 2]);
  assert.deepEqual(await f.rows(), [{ id: 1n, name: 'second' }]);
});

test('a running sink rejects a recreated table and keeps queued records unacknowledged', async t => {
  const f = await fixture(t);
  const sink = await f.start();
  await sink.writeBatch([event(1, 'c', { id: 1, name: 'first' })]);
  const original = await f.open();
  await rename(f.location, join(f.root, 'old'));
  const replacement = await LocalTable.create(f.location, original.schema);
  const ack = () => assert.fail('unexpected acknowledgement');
  const write = sink.writeBatch([event(2, 'c', { id: 2, name: 'second' })], ack);
  const queued = sink.writeBatch([event(3, 'c', { id: 3, name: 'third' })], ack);
  await Promise.all([assert.rejects(write, /destination.*replaced/), assert.rejects(queued, /destination.*replaced/)]);
  assert.equal((await f.open()).metadataLocation, replacement.metadataLocation);
  assert.deepEqual(await f.rows(), []);
  await replacement.updateProperties({ [checkpointKey]: original.metadata.properties[checkpointKey] });
  await assert.rejects(f.start(), /another Iceberg table/);
});

test('a rolled-back main snapshot blocks delivery and restart until its checkpoint is restored', async t => {
  const f = await fixture(t);
  const sink = await f.start();
  await sink.writeBatch([event(1, 'c', { id: 1, name: 'first' })]);
  const first = (await f.open()).currentSnapshot()['snapshot-id'];
  await sink.writeBatch([event(2, 'u', { id: 1, name: 'second' })]);
  const latest = await f.open();
  const rolledBack = await latest.rollback(first);
  const next = event(3, 'c', { id: 2, name: 'third' });
  await assert.rejects(sink.writeBatch([next], () => assert.fail('unexpected acknowledgement')), /snapshot/);
  await assert.rejects(f.start(), /snapshot/);
  assert.equal((await f.open()).metadataLocation, rolledBack.metadataLocation);
  assert.deepEqual(await f.rows(), [{ id: 1n, name: 'first' }]);
  await rolledBack.setCurrentSnapshot(latest.currentSnapshot()['snapshot-id']);
  const resumed = await f.start();
  await (await f.open()).updateProperties({ owner: 'sales' });
  await resumed.writeBatch([next]);
  assert.deepEqual(await f.rows(), [{ id: 1n, name: 'second' }, { id: 2n, name: 'third' }]);
});

test('a live writer detects checkpoint removal even when the snapshot stays current', async t => {
  const f = await fixture(t);
  const sink = await f.start();
  await sink.writeBatch([event(1, 'c', { id: 1, name: 'first' })]);
  const changed = await (await f.open()).updateProperties({}, [checkpointKey]);
  await assert.rejects(sink.writeBatch([event(2, 'd', { id: 1 })], () => assert.fail('unexpected acknowledgement')),
    /checkpoint changed/);
  assert.equal((await f.open()).metadataLocation, changed.metadataLocation);
  assert.deepEqual(await f.rows(), [{ id: 1n, name: 'first' }]);
});

test('legacy checkpoints upgrade on the next write and survive file compaction', async t => {
  const f = await fixture(t);
  const first = await f.start();
  await first.writeBatch([event(1, 'c', { id: 1, name: 'first' })]);
  await first.close();
  const table = await f.open();
  const { source, kind, offset } = JSON.parse(table.metadata.properties[checkpointKey]);
  await table.updateProperties({ [checkpointKey]: JSON.stringify({ source, kind, offset }) });
  const resumed = await f.start();
  await resumed.writeBatch([event(2, 'c', { id: 2, name: 'second' })]);
  const upgraded = await f.open();
  const pin = JSON.parse(upgraded.metadata.properties[checkpointKey]);
  assert.equal(pin.tableId, table.uuid());
  assert.equal(pin.snapshotId, String(upgraded.currentSnapshot()['snapshot-id']));
  const compacted = await upgraded.compact({ selection: { rewriteAll: true } });
  assert.equal(compacted.currentSnapshot().summary.operation, 'replace');
  const next = await f.start();
  await next.writeBatch([event(3, 'd', { id: 1 })]);
  await assert.rejects(resumed.writeBatch([event(4, 'd', { id: 2 })]), /checkpoint changed/);
  assert.deepEqual(await f.rows(), [{ id: 2n, name: 'second' }]);
});

test('SQLite replays verify change tokens while allowing multiple records from one key change', async t => {
  const f = await fixture(t);
  const sink = await f.start();
  const change = (id, op, token) => event(0, op, { id, name: 'order' }, {
    sourceOffset: { change_id: 7n, snapshot: 'false', change_token: token },
  });
  const token = 'A'.repeat(32);
  await sink.writeBatch([change(1, 'd', token)]);
  await sink.writeBatch([change(2, 'c', token)]);
  const committed = await f.open();
  const resumed = await f.start();
  await resumed.writeBatch([change(2, 'c', token)]);
  await assert.rejects(resumed.writeBatch([change(3, 'c', 'B'.repeat(32))],
    () => assert.fail('unexpected acknowledgement')), /SQLite.*token/);
  assert.equal((await f.open()).metadataLocation, committed.metadataLocation);
  assert.deepEqual(await f.rows(), [{ id: 2n, name: 'order' }]);
});

test('commits rows and source position together, then replays a lost acknowledgement', async t => {
  const f = await fixture(t);
  const sink = await f.start();
  const id = 9007199254740993n;
  const input = [
    event('2/1', 'c', { id, name: 'first' }), event('2/1', 'u', { id, name: 'final' }),
    event('2/1', 'c', { id: 2, name: null }), event('2/1', 'd', { id: 3 }),
  ];
  const before = await f.open();
  await assert.rejects(sink.writeBatch(input, () => { throw new Error('lost acknowledgement'); }), /lost acknowledgement/);
  const committed = await f.open();
  assert.equal(committed.metadataVersion, before.metadataVersion + 1);
  assert.equal(JSON.parse(committed.metadata.properties['debezium.checkpoint.v1']).offset, '8589934593');
  assert.deepEqual(await f.rows(), [{ id: 2n, name: null }, { id, name: 'final' }]);
  const resumed = await f.start();
  const acknowledged = [];
  await resumed.writeBatch(input, record => acknowledged.push(record));
  assert.deepEqual(acknowledged, input);
  assert.equal((await f.open()).metadataLocation, committed.metadataLocation);
  await resumed.writeBatch([event('2/2', 'd', { id }, { value: { op: 'd', before: null } }), event('2/2', null, { id })]);
  await resumed.writeBatch(input);
  assert.deepEqual(await f.rows(), [{ id: 2n, name: null }]);
});

test('accepts multiple rows at one position and isolates composite keys and topics', async t => {
  const f = await fixture(t, true);
  const sink = await f.start();
  const a = { tenant: 'a,b', id: 1n, name: 'first' };
  const b = { tenant: 'b', id: 1n, name: 'second' };
  await sink.writeBatch([event(1n, 'r', a)]);
  await sink.writeBatch([event(1n, 'r', b)]);
  assert.equal((await f.rows()).length, 2);
  await sink.writeBatch([event(2n, 'u', { ...a, name: 'changed' })]);
  await sink.writeBatch([event(2n, 'd', b), event(3n, 'd', a, { topic: 'app.other' })]);
  assert.deepEqual(await f.rows(), [{ ...a, name: 'changed' }]);
  await assert.rejects(sink.writeBatch([event(3n, 'd', a, { sourcePartition: { server: 'foreign' } })]), /another CDC source/);
});

test('malformed input leaves the target and all queued offsets untouched', async t => {
  const f = await fixture(t);
  const sink = await f.start();
  const old = await f.open();
  const row = { id: 1, name: 'changed' };
  const ack = () => assert.fail('unexpected acknowledgement');
  const invalid = sink.writeBatch([event(1, 'c', row), event(2, 'u', { ...row, id: null })], ack);
  const queued = sink.writeBatch([event(3, 'c', row)], ack);
  await Promise.all([assert.rejects(invalid, /null Iceberg key/), assert.rejects(queued, /null Iceberg key/)]);
  assert.equal((await f.open()).metadataLocation, old.metadataLocation);
  await assert.rejects(sink.writeBatch([]), /not running/);
  assert.throws(() => IcebergServerSink.fromConfig({}), /location/);
  const ordered = await f.start();
  await assert.rejects(ordered.writeBatch([event(2, 'c', row), event(1, 'd', row)], ack), /ordered/);
  const wrongKey = await f.start();
  await assert.rejects(wrongKey.writeBatch([event(3, 'u', row, { key: { name: 'changed' } })], ack), /source primary key/);
  assert.equal((await f.open()).metadataLocation, old.metadataLocation);
});

test('a real SQLite server captures the initial table, key changes, updates and deletes', async t => {
  const f = await fixture(t);
  const databaseFilePath = join(f.root, 'source.db');
  const db = new DatabaseSync(databaseFilePath);
  db.exec("PRAGMA journal_mode=WAL; CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT); INSERT INTO items VALUES (1,'one'), (2,'two')");
  const offsets = new MemorySourceOffsetStore();
  const server = DebeziumServer.builder({
    connector: new SqliteSourceConnector({ databaseFilePath, topicPrefix: 'app', pollIntervalMs: 5 }),
    config: { ...f.config, 'max.batch.size': '1' }, offsets,
  }).build();
  const running = server.run();
  const timeout = AbortSignal.timeout(10000);
  let failure;
  void running.catch(error => { failure = error; });
  async function until(expected) {
    while (true) {
      if (failure) throw failure;
      timeout.throwIfAborted();
      const rows = await f.rows();
      if (JSON.stringify(rows.map(({ id, name }) => [Number(id), name])) === JSON.stringify(expected)) return;
      await delay(15);
    }
  }
  try {
    await until([[1, 'one'], [2, 'two']]);
    db.exec("UPDATE items SET id=3,name='three' WHERE id=1; DELETE FROM items WHERE id=2; INSERT INTO items VALUES (4,'four')");
    await until([[3, 'three'], [4, 'four']]);
    db.exec("UPDATE items SET name='new' WHERE id=3");
    await until([[3, 'new'], [4, 'four']]);
    db.exec("BEGIN; ALTER TABLE items ADD COLUMN note TEXT; INSERT INTO items VALUES (5, 'five', 'added'); COMMIT");
    await until([[3, 'new'], [4, 'four'], [5, 'five']]);
  } finally {
    await server.stop().finally(async () => { await offsets.close(); db.close(); });
  }
});
