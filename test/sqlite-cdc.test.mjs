import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { MemorySourceOffsetStore, SourceWorker, SqliteSourceConnector } from '../dist/index.js';

async function databaseFixture() {
  const directory = await mkdtemp(join(tmpdir(), 'debezium-sqlite-'));
  const path = join(directory, 'source.db');
  const database = new DatabaseSync(path);
  database.exec(`
    PRAGMA journal_mode = WAL;
    CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL);
    INSERT INTO items VALUES (1, 'one'), (2, 'two'), (3, 'three');
  `);
  return {
    path,
    database,
    async close() {
      database.close();
      await rm(directory, { recursive: true, force: true });
    },
  };
}

function workerFor(path, offsets, writer, options = {}) {
  return new SourceWorker({
    connector: new SqliteSourceConnector({
      databaseFilePath: path,
      topicPrefix: 'app',
      pollIntervalMs: 5,
      cdcLogBatchSize: 2,
      ...options,
    }),
    config: { 'max.batch.size': '1' },
    offsets,
    writer,
  });
}

function operation(record) {
  if (record.value === null) return 'tombstone';
  return record.valueSchema?.field('op') === undefined ? 'schema' : record.value.get('op');
}

test('SQLite snapshots consistently and streams changes made during the snapshot', async () => {
  const fixture = await databaseFixture();
  const offsets = new MemorySourceOffsetStore();
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(new Error('Timed out waiting for changes')), 8000);
  const received = [];
  let changed = false;
  try {
    const worker = workerFor(fixture.path, offsets, {
      async writeBatch(records) {
        for (const record of records) {
          const op = operation(record);
          received.push({ op, record });
          if (op === 'schema' && !changed) {
            changed = true;
            fixture.database.exec(`
              BEGIN;
              UPDATE items SET name = 'updated' WHERE id = 1;
              INSERT INTO items VALUES (4, 'four');
              DELETE FROM items WHERE id = 2;
              COMMIT;
            `);
          }
          if (op === 'tombstone') setImmediate(() => controller.abort());
        }
      },
    });
    await worker.run({ signal: controller.signal });
    assert.deepEqual(received.map(({ op }) => op), ['schema', 'r', 'r', 'r', 'u', 'c', 'd', 'tombstone']);
    assert.equal(received[1].record.value.get('after').get('name'), 'one');
    assert.equal(received[4].record.value.get('after').get('name'), 'updated');
    assert.equal(received[6].record.key.get('id'), 2n);
    assert.equal(received[7].record.value, null);
    assert.equal((await offsets.getOffset({ server: 'app' })).snapshot, 'false');
  } finally {
    clearTimeout(timeout);
    await offsets.close();
    await fixture.close();
  }
});

test('SQLite restarts an interrupted snapshot and records its completion', async () => {
  const fixture = await databaseFixture();
  const offsets = new MemorySourceOffsetStore();
  const failure = new Error('sink unavailable');
  let reads = 0;
  try {
    const first = workerFor(fixture.path, offsets, {
      async writeBatch(records) {
        for (const record of records) {
          if (operation(record) === 'r' && ++reads === 2) throw failure;
        }
      },
    }, { snapshotMode: 'initial_only' });
    await assert.rejects(first.run(), failure);
    assert.equal((await offsets.getOffset({ server: 'app' })).snapshot, 'true');

    const replayed = [];
    const second = workerFor(fixture.path, offsets, {
      async writeBatch(records) { replayed.push(...records.filter((record) => operation(record) === 'r')); },
    }, { snapshotMode: 'initial_only' });
    await second.run();
    assert.deepEqual(replayed.map((record) => record.key.get('id')), [1n, 2n, 3n]);
    assert.equal((await offsets.getOffset({ server: 'app' })).snapshot, 'last');
  } finally {
    await offsets.close();
    await fixture.close();
  }
});

test('SQLite replays a delete and tombstone when delivery stops between them', async () => {
  const fixture = await databaseFixture();
  const offsets = new MemorySourceOffsetStore();
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(new Error('Capture timed out')), 8000);
  const failure = new Error('tombstone delivery failed');
  let running;
  try {
    const first = workerFor(fixture.path, offsets, {
      async writeBatch(records) {
        if (records.some((record) => operation(record) === 'tombstone')) throw failure;
      },
    });
    running = first.run({ signal: controller.signal });
    void running.catch(() => undefined);
    while ((await offsets.getOffset({ server: 'app' }))?.snapshot !== 'last') {
      controller.signal.throwIfAborted();
      await delay(10);
    }
    const before = await offsets.getOffset({ server: 'app' });
    fixture.database.exec('DELETE FROM items WHERE id = 1');
    await assert.rejects(running, failure);
    assert.deepEqual(await offsets.getOffset({ server: 'app' }), before);

    const replayed = [];
    const second = workerFor(fixture.path, offsets, {
      async writeBatch(records) {
        replayed.push(...records.map(operation));
        if (replayed.includes('tombstone')) setImmediate(() => controller.abort());
      },
    });
    running = second.run({ signal: controller.signal });
    await running;
    assert.deepEqual(replayed, ['d', 'tombstone']);
  } finally {
    clearTimeout(timeout);
    controller.abort();
    await running?.catch(() => undefined);
    await offsets.close();
    await fixture.close();
  }
});
