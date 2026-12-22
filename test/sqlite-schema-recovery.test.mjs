import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { MemorySourceOffsetStore, SourceWorker, SqliteSourceConnector, stringifyJson } from '../dist/index.js';

async function fixture() {
  const directory = await mkdtemp(join(tmpdir(), 'sqlite-schema-recovery-'));
  const path = join(directory, 'source.db');
  const database = new DatabaseSync(path);
  database.exec("PRAGMA journal_mode=WAL; CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT); INSERT INTO items VALUES (1, 'one')");
  const offsets = new MemorySourceOffsetStore();
  return {
    database, offsets,
    worker(writer, options = {}) {
      return new SourceWorker({
        connector: new SqliteSourceConnector({
          databaseFilePath: path, topicPrefix: 'app', pollIntervalMs: 5,
          cdcLogBatchSize: 2, ...options,
        }),
        config: { 'max.batch.size': '1' }, offsets, writer,
      });
    },
    async close() { await offsets.close(); database.close(); await rm(directory, { recursive: true, force: true }); },
  };
}

function event(record) {
  const value = record.value === null ? null : JSON.parse(stringifyJson(record.value));
  return { topic: record.topic, op: value?.op ?? 'schema', value, offset: record.sourceOffset };
}

async function until(predicate, signal) {
  while (!await predicate()) {
    signal.throwIfAborted();
    await delay(5);
  }
}

test('SQLite snapshots new tables and preserves queued schemas across a live alteration', { timeout: 10000 }, async () => {
  const f = await fixture();
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(new Error('timed out')), 8000);
  const received = [];
  let running;
  try {
    running = f.worker({ async writeBatch(records) { received.push(...records.map(event)); } },
      { snapshotMode: 'no_data' }).run({ signal: controller.signal });
    void running.catch(() => undefined);
    await until(() => f.database.prepare("SELECT COUNT(*) AS n FROM sqlite_master WHERE type='trigger' AND name GLOB '__debezium_cdc_*'").get().n === 3, controller.signal);
    f.database.exec("INSERT INTO items VALUES (2, 'two'); ALTER TABLE items ADD COLUMN label TEXT DEFAULT 'default'; UPDATE items SET label='updated' WHERE id=2; CREATE TABLE other (id INTEGER PRIMARY KEY, value TEXT); INSERT INTO other VALUES (9, 'nine')");
    await until(() => received.some(e => e.topic === 'app.other' && e.op === 'r') &&
      received.filter(e => e.topic === 'app.items' && e.op === 'r').length === 2, controller.signal);
    f.database.exec("INSERT INTO items VALUES (3, 'three', 'new')");
    await until(() => received.some(e => e.topic === 'app.items' && e.op === 'c' && e.value.after?.id === 3), controller.signal);
    const oldCreate = received.find(e => e.topic === 'app.items' && e.op === 'c' && e.value.after?.id === 2);
    assert.ok(oldCreate);
    assert.equal(Object.hasOwn(oldCreate.value.after, 'label'), false);
    assert.deepEqual(received.filter(e => e.topic === 'app.items' && e.op === 'r')
      .map(e => [e.value.after.id, e.value.after.label]).sort((a, b) => a[0] - b[0]), [[1, 'default'], [2, 'updated']]);
    assert.equal(received.find(e => e.topic === 'app.items' && e.op === 'c' && e.value.after?.id === 3).value.after.label, 'new');
    assert.equal(received.find(e => e.topic === 'app.other' && e.op === 'r').value.after.value, 'nine');
    assert.ok(received.some(e => e.op === 'schema'));
  } finally {
    clearTimeout(timeout);
    controller.abort();
    await running?.catch(() => undefined);
    await f.close();
  }
});

test('SQLite resumes a staged table snapshot after delivery fails', { timeout: 10000 }, async () => {
  const f = await fixture();
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(new Error('timed out')), 8000);
  let running;
  try {
    await f.worker({ async writeBatch() {} }, { snapshotMode: 'initial_only' }).run();
    f.database.exec("UPDATE items SET name='before' WHERE id=1; ALTER TABLE items ADD COLUMN label TEXT DEFAULT 'x'; INSERT INTO items VALUES (2,'two','y')");
    const first = [];
    const failure = new Error('delivery failed');
    await assert.rejects(f.worker({
      async writeBatch(records) {
        const events = records.map(event);
        if (events.some(e => e.op === 'r' && e.value.after.id === 2)) throw failure;
        first.push(...events);
      },
    }).run({ signal: controller.signal }), failure);
    const resumed = [];
    running = f.worker({ async writeBatch(records) { resumed.push(...records.map(event)); } })
      .run({ signal: controller.signal });
    void running.catch(() => undefined);
    await until(() => resumed.some(e => e.op === 'r' && e.value.after.id === 2), controller.signal);
    const all = [...first, ...resumed];
    assert.ok(all.some(e => e.op === 'u' && e.value.before.name === 'one'));
    assert.deepEqual(all.filter(e => e.op === 'r').map(e => [e.value.after.id, e.value.after.label]).sort((a, b) => a[0] - b[0]), [[1, 'x'], [2, 'y']]);
  } finally {
    clearTimeout(timeout);
    controller.abort();
    await running?.catch(() => undefined);
    await f.close();
  }
});

test('excluding a table does not emit a drop event', { timeout: 10000 }, async () => {
  const f = await fixture();
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(new Error('timed out')), 8000);
  let running;
  try {
    f.database.exec('CREATE TABLE other (id INTEGER PRIMARY KEY); INSERT INTO other VALUES (9)');
    await f.worker({ async writeBatch() {} }, { snapshotMode: 'initial_only' }).run();
    f.database.exec("INSERT INTO items VALUES (2, 'two')");
    const received = [];
    running = f.worker({ async writeBatch(records) { received.push(...records.map(event)); } },
      { tableIncludeList: ['items'] }).run({ signal: controller.signal });
    void running.catch(() => undefined);
    await until(() => received.some(e => e.topic === 'app.items' && e.op === 'c'), controller.signal);
    assert.equal(received.some(e => e.value?.tableChanges?.some(change => change.type === 'DROP')), false);
  } finally {
    clearTimeout(timeout);
    controller.abort();
    await running?.catch(() => undefined);
    await f.close();
  }
});

test('recreated tables clear their previous state before snapshotting', { timeout: 10000 }, async () => {
  const f = await fixture();
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(new Error('timed out')), 8000);
  let running;
  try {
    await f.worker({ async writeBatch() {} }, { snapshotMode: 'initial_only' }).run();
    f.database.exec("DROP TABLE items; CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT); INSERT INTO items VALUES (2, 'two')");
    const received = [];
    running = f.worker({ async writeBatch(records) { received.push(...records.map(event)); } })
      .run({ signal: controller.signal });
    void running.catch(() => undefined);
    await until(() => received.some(e => e.topic === 'app.items' && e.op === 'r'), controller.signal);
    assert.deepEqual(received.filter(e => e.op === 'schema').map(e => e.value.tableChanges[0].type), ['DROP', 'CREATE']);
    assert.equal(received.find(e => e.op === 'r').value.after.id, 2);
  } finally {
    clearTimeout(timeout);
    controller.abort();
    await running?.catch(() => undefined);
    await f.close();
  }
});
