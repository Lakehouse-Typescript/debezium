import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { defineSchema, optional, required } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import {
  DebeziumServer, IcebergServerSink, MemorySourceOffsetStore, SourceRecord, SqliteSourceConnector,
} from '../dist/index.js';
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
  return { root, config, open, async rows() {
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
