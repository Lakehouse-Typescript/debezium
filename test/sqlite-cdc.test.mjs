import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { SourceWorker, SqliteSourceConnector, stringifyJson } from '../dist/index.js';
import { EngineOffsetCommitStore } from '../dist/engine/offset-commit-policy.js';
import { StoredOffsetStore } from '../scripts/fixtures/stored-offsets.mjs';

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

test('SQLite preserves temporal text and full REAL precision in snapshots and changes', async () => {
  const fixture = await databaseFixture();
  const offsets = new StoredOffsetStore();
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(new Error('Capture timed out')), 8000);
  const rows = [];
  let running;
  try {
    fixture.database.exec('CREATE TABLE readings (id INTEGER PRIMARY KEY, day DATE, stamp DATETIME, amount REAL)');
    const insert = fixture.database.prepare('INSERT INTO readings VALUES (?, ?, ?, ?)');
    insert.run(1, '2024-02-29', '2024-02-29 12:34:56.123456', 0.10000000000000002);
    running = workerFor(fixture.path, offsets, {
      async writeBatch(records) {
        for (const record of records) {
          if (!['r', 'c'].includes(operation(record)) || record.value.get('source').get('table') !== 'readings') continue;
          const after = record.value.get('after');
          rows.push([after.get('day'), after.get('stamp'), after.get('amount')]);
          if (operation(record) === 'r') insert.run(2, '2025-01-01', '2025-01-01 01:02:03.987654', 1.2345678901234567);
          else setImmediate(() => controller.abort());
        }
      },
    }).run({ signal: controller.signal });
    await running;
    assert.deepEqual(rows, [
      ['2024-02-29', '2024-02-29 12:34:56.123456', 0.10000000000000002],
      ['2025-01-01', '2025-01-01 01:02:03.987654', 1.2345678901234567],
    ]);
  } finally {
    clearTimeout(timeout);
    controller.abort();
    await running?.catch(() => undefined);
    await offsets.close();
    await fixture.close();
  }
});

test('SQLite waits asynchronously for an active writer before taking a snapshot', async () => {
  const fixture = await databaseFixture();
  const offsets = new StoredOffsetStore();
  let released = false;
  fixture.database.exec("BEGIN IMMEDIATE; INSERT INTO items VALUES (4, 'four')");
  const release = setTimeout(() => {
    fixture.database.exec('COMMIT');
    released = true;
  }, 50);
  const rows = [];
  try {
    await workerFor(fixture.path, offsets, {
      async writeBatch(records) {
        rows.push(...records.filter((record) => operation(record) === 'r').map((record) => record.key.get('id')));
      },
    }, { snapshotMode: 'initial_only' }).run();
    assert.equal(released, true);
    assert.deepEqual(rows, [1n, 2n, 3n, 4n]);
  } finally {
    clearTimeout(release);
    if (!released) fixture.database.exec('ROLLBACK');
    await offsets.close();
    await fixture.close();
  }
});

test('SQLite captures both changes from REPLACE when recursive triggers are enabled', async () => {
  const fixture = await databaseFixture();
  const offsets = new StoredOffsetStore();
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(new Error('Capture timed out')), 8000);
  const received = [];
  let running;
  try {
    fixture.database.exec('PRAGMA recursive_triggers = ON');
    running = workerFor(fixture.path, offsets, {
      async writeBatch(records) {
        for (const record of records) {
          received.push(record);
          if (operation(record) === 'c') setImmediate(() => controller.abort());
        }
      },
    }).run({ signal: controller.signal });
    void running.catch(() => undefined);
    while ((await offsets.getOffset({ server: 'app' }))?.snapshot !== 'last') {
      controller.signal.throwIfAborted();
      await delay(10);
    }
    fixture.database.exec("INSERT OR REPLACE INTO items VALUES (1, 'replacement')");
    await running;
    assert.deepEqual(received.map(operation).slice(-3), ['d', 'tombstone', 'c']);
    assert.equal(received.at(-3).value.get('before').get('name'), 'one');
    assert.equal(received.at(-1).value.get('after').get('name'), 'replacement');
  } finally {
    clearTimeout(timeout);
    controller.abort();
    await running?.catch(() => undefined);
    await offsets.close();
    await fixture.close();
  }
});

test('SQLite emits nested row fields in JSON', async () => {
  const fixture = await databaseFixture();
  const offsets = new StoredOffsetStore();
  const rows = [];
  try {
    await workerFor(fixture.path, offsets, {
      async writeBatch(records) {
        for (const record of records) {
          if (operation(record) === 'r') rows.push(JSON.parse(stringifyJson(record.value)).after);
        }
      },
    }, { snapshotMode: 'initial_only' }).run();
    assert.deepEqual(rows, [
      { id: 1, name: 'one' }, { id: 2, name: 'two' }, { id: 3, name: 'three' },
    ]);
  } finally {
    await offsets.close();
    await fixture.close();
  }
});

test('SQLite rejects numeric values that would lose integer precision', async () => {
  const fixture = await databaseFixture();
  const offsets = new StoredOffsetStore();
  try {
    fixture.database.exec(`
      CREATE TABLE amounts (id INTEGER PRIMARY KEY, amount NUMERIC);
      INSERT INTO amounts VALUES (1, 9007199254740993);
    `);
    await assert.rejects(workerFor(fixture.path, offsets, {
      async writeBatch() {},
    }, { snapshotMode: 'initial_only' }).run(), /amount exceeds the exact number range/);
  } finally {
    await offsets.close();
    await fixture.close();
  }
});

test('SQLite retains the log when a buffered checkpoint cannot be flushed', async () => {
  const fixture = await databaseFixture();
  const backing = new StoredOffsetStore();
  const failure = new Error('checkpoint unavailable');
  const commitBatch = backing.commitBatch.bind(backing);
  backing.commitBatch = async () => { throw failure; };
  const offsets = new EngineOffsetCommitStore(backing, { performCommit: () => false });
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(new Error('Capture timed out')), 8000);
  let running;
  try {
    running = workerFor(fixture.path, offsets, {
      async writeBatch() {},
    }, { snapshotMode: 'no_data', logCompactionThreshold: 1 }).run({ signal: controller.signal });
    void running.catch(() => undefined);
    while (fixture.database.prepare(
      "SELECT COUNT(*) AS count FROM sqlite_master WHERE type = 'trigger' AND name GLOB '__debezium_cdc_*'",
    ).get().count === 0) {
      controller.signal.throwIfAborted();
      await delay(10);
    }
    fixture.database.exec("INSERT INTO items VALUES (4, 'four')");
    await assert.rejects(running, failure);
    const { log_table: log } = fixture.database.prepare(
      'SELECT log_table FROM _debezium_cdc_capture_state',
    ).get();
    assert.equal(fixture.database.prepare('SELECT COUNT(*) AS count FROM "' + log + '"').get().count, 1);
    assert.equal(await backing.getOffset({ server: 'app' }), null);
  } finally {
    clearTimeout(timeout);
    controller.abort();
    await running?.catch(() => undefined);
    backing.commitBatch = commitBatch;
    await offsets.close();
    await backing.close();
    await fixture.close();
  }
});

test('SQLite compacts after a snapshot without blocking or losing a concurrent insert', async () => {
  const fixture = await databaseFixture();
  const offsets = new StoredOffsetStore();
  const controller = new AbortController();
  const delivered = [];
  try {
    await workerFor(fixture.path, offsets, { async writeBatch() {} }, { snapshotMode: 'initial_only' }).run();
    fixture.database.exec("INSERT INTO items VALUES (4, 'four')");
    const { log_table: log } = fixture.database.prepare('SELECT log_table FROM _debezium_cdc_capture_state').get();
    const retained = fixture.database.prepare('SELECT change_id FROM "' + log + '" ORDER BY change_id');

    await workerFor(fixture.path, offsets, {
      async writeBatch(records) {
        for (const record of records) {
          const op = operation(record);
          if (op === 'schema') {
            // The snapshot already has a read transaction. Writing here prevents
            // it from upgrading that transaction to delete the first log row.
            fixture.database.exec("INSERT INTO items VALUES (5, 'five')");
            continue;
          }
          delivered.push([op, record.key.get('id')]);
          if (op === 'c') {
            assert.deepEqual(retained.all().map(row => row.change_id), [2]);
            setImmediate(() => controller.abort());
          }
        }
      },
    }, { snapshotMode: 'always', logCompactionThreshold: 1 }).run({
      signal: AbortSignal.any([controller.signal, AbortSignal.timeout(5000)]),
    });
    assert.deepEqual(delivered, [['r', 1n], ['r', 2n], ['r', 3n], ['r', 4n], ['c', 5n]]);
    assert.deepEqual(retained.all(), []);
    assert.equal((await offsets.getOffset({ server: 'app' })).change_id, 2n);
  } finally {
    controller.abort();
    await offsets.close();
    await fixture.close();
  }
});

test('SQLite waits for the final snapshot checkpoint before compacting, including on an empty retry', async () => {
  const fixture = await databaseFixture();
  const backing = new StoredOffsetStore();
  const periodic = () => new EngineOffsetCommitStore(backing, { performCommit: () => false });
  const options = { snapshotMode: 'initial_only', logCompactionThreshold: 1 };
  const writer = { async writeBatch() {} };
  const failure = new Error('snapshot checkpoint unavailable');
  try {
    await workerFor(fixture.path, backing, writer, options).run();
    fixture.database.exec("INSERT INTO items VALUES (4, 'four')");
    const { log_table: log } = fixture.database.prepare('SELECT log_table FROM _debezium_cdc_capture_state').get();
    const retained = fixture.database.prepare('SELECT change_id FROM "' + log + '" ORDER BY change_id');
    // Start another snapshot with a populated log and lose its final flush.
    await backing.replaceOffsets([]);
    const commitBatch = backing.commitBatch.bind(backing);
    backing.commitBatch = async entries => {
      if (entries.some(entry => entry.offset.snapshot === 'last')) throw failure;
      await commitBatch(entries);
    };
    await assert.rejects(workerFor(fixture.path, periodic(), writer, options).run(), failure);
    assert.equal((await backing.getOffset({ server: 'app' })).snapshot, 'true');
    assert.deepEqual(retained.all().map(row => row.change_id), [1]);

    backing.commitBatch = commitBatch;
    fixture.database.exec('DELETE FROM items');
    const markers = [];
    await workerFor(fixture.path, periodic(), {
      async writeBatch(records) {
        for (const record of records) markers.push([operation(record), record.sourceOffset.snapshot]);
      },
    }, options).run();
    assert.deepEqual(markers, [['schema', 'last']]);
    assert.equal((await backing.getOffset({ server: 'app' })).change_id, 5n);
    assert.deepEqual(retained.all(), []);
  } finally {
    await backing.close();
    await fixture.close();
  }
});

test('SQLite counts retained log rows across restarts and gaps in change ids', async () => {
  const fixture = await databaseFixture();
  const offsets = new StoredOffsetStore();
  try {
    await workerFor(fixture.path, offsets, { async writeBatch() {} }, { snapshotMode: 'initial_only' }).run();
    const { log_table: log } = fixture.database.prepare('SELECT log_table FROM _debezium_cdc_capture_state').get();
    const depth = fixture.database.prepare('SELECT COUNT(*) AS n FROM "' + log + '"');
    const depths = [];
    const capture = async (until) => {
      const controller = new AbortController();
      await workerFor(fixture.path, offsets, {
        async writeBatch(records) {
          for (const record of records) {
            depths.push(depth.get().n);
            if (record.key.get('id') === until) setImmediate(() => controller.abort());
          }
        },
      }, { cdcLogBatchSize: 1, logCompactionThreshold: 3 }).run({
        signal: AbortSignal.any([controller.signal, AbortSignal.timeout(5000)]),
      });
    };
    fixture.database.exec("INSERT INTO items VALUES (4, 'four')");
    await capture(4n);
    fixture.database.prepare('UPDATE sqlite_sequence SET seq = ? WHERE name = ?').run(9007199254740992n, log);
    fixture.database.exec("INSERT INTO items VALUES (5, 'five'), (6, 'six'), (7, 'seven')");
    await capture(7n);
    assert.deepEqual(depths, [1, 4, 4, 1]);
    assert.equal(depth.get().n, 1);
    assert.equal((await offsets.getOffset({ server: 'app' })).change_id, 9007199254740995n);
  } finally {
    await offsets.close();
    await fixture.close();
  }
});

test('independent SQLite captures keep their own logs and filters', async () => {
  const fixture = await databaseFixture();
  fixture.database.exec("CREATE TABLE other (id INTEGER PRIMARY KEY, name TEXT)");
  const fastOffsets = new StoredOffsetStore();
  const slowOffsets = new StoredOffsetStore();
  const fast = new AbortController();
  const slow = new AbortController();
  const timeout = setTimeout(() => {
    fast.abort(new Error('Capture timed out'));
    slow.abort(new Error('Capture timed out'));
  }, 8000);
  let releaseSlow;
  const held = new Promise(resolve => { releaseSlow = resolve; });
  let fastReceived;
  const received = new Promise(resolve => { fastReceived = resolve; });
  const slowRows = [];
  let fastRun;
  let slowRun;
  try {
    fastRun = workerFor(fixture.path, fastOffsets, {
      async writeBatch(records) {
        if (records.some(record => operation(record) === 'c')) {
          fastReceived();
          setImmediate(() => fast.abort());
        }
      },
    }, { snapshotMode: 'no_data', captureId: 'fast', tableIncludeList: ['items'], logCompactionThreshold: 1 })
      .run({ signal: fast.signal });
    slowRun = workerFor(fixture.path, slowOffsets, {
      async writeBatch(records) {
        for (const record of records) {
          if (operation(record) === 'c') {
            await held;
            slowRows.push(record.key.get('id'));
            setImmediate(() => slow.abort());
          }
        }
      },
    }, { snapshotMode: 'no_data', captureId: 'slow', tableIncludeList: ['items'], logCompactionThreshold: 1 })
      .run({ signal: slow.signal });
    void fastRun.catch(() => undefined);
    void slowRun.catch(() => undefined);
    while (fixture.database.prepare(
      "SELECT COUNT(*) AS count FROM sqlite_master WHERE type = 'trigger' AND name GLOB '__debezium_cdc_*'",
    ).get().count < 6) {
      fast.signal.throwIfAborted();
      await delay(10);
    }
    fixture.database.exec("INSERT INTO items VALUES (4, 'four')");
    await received;
    await fastRun;
    releaseSlow();
    await slowRun;
    assert.deepEqual(slowRows, [4n]);
    assert.equal(fixture.database.prepare('SELECT COUNT(*) AS count FROM _debezium_cdc_capture_state').get().count, 2);
  } finally {
    clearTimeout(timeout);
    releaseSlow();
    fast.abort();
    slow.abort();
    await Promise.allSettled([fastRun, slowRun]);
    await fastOffsets.close();
    await slowOffsets.close();
    await fixture.close();
  }
});

test('SQLite detects schema changes while a capture is stopped', async () => {
  const fixture = await databaseFixture();
  const offsets = new StoredOffsetStore();
  try {
    await workerFor(fixture.path, offsets, { async writeBatch() {} }, { snapshotMode: 'initial_only' }).run();
    fixture.database.exec('ALTER TABLE items RENAME COLUMN name TO title');
    await assert.rejects(
      workerFor(fixture.path, offsets, { async writeBatch() {} }, { schemaChangeMode: 'fail' }).run(),
      /capture schema changed while stopped/,
    );
  } finally {
    await offsets.close();
    await fixture.close();
  }
});

test('SQLite requires explicit ownership when adopting a shared log', async () => {
  const fixture = await databaseFixture();
  const offsets = new StoredOffsetStore();
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(new Error('Capture timed out')), 8000);
  let running;
  try {
    fixture.database.exec(`
      CREATE TABLE _debezium_cdc_log (
        change_id INTEGER PRIMARY KEY AUTOINCREMENT, table_name TEXT NOT NULL,
        operation TEXT NOT NULL, old_row_data TEXT, new_row_data TEXT, committed_at INTEGER NOT NULL
      );
      INSERT INTO _debezium_cdc_log VALUES
        (1, 'items', 'c', NULL, '{"id":{"$debezium_integer":"4"},"name":"four"}', 1700000000000);
      CREATE TRIGGER __debezium_cdc_111111111111111111111111_ai AFTER INSERT ON items
      BEGIN SELECT 1; END;
    `);
    await offsets.commit({ server: 'app' }, { change_id: 0n, snapshot: 'false' });
    await assert.rejects(workerFor(fixture.path, offsets, { async writeBatch() {} }).run(), /adoptLegacyLog/);
    const rows = [];
    running = workerFor(fixture.path, offsets, {
      async writeBatch(records) {
        for (const record of records) {
          if (operation(record) === 'c') {
            rows.push(record.key.get('id'));
            setImmediate(() => controller.abort());
          }
        }
      },
    }, { adoptLegacyLog: true }).run({ signal: controller.signal });
    await running;
    assert.deepEqual(rows, [4n]);
    assert.equal(fixture.database.prepare(
      "SELECT COUNT(*) AS count FROM sqlite_master WHERE name = '__debezium_cdc_111111111111111111111111_ai'",
    ).get().count, 0);
  } finally {
    clearTimeout(timeout);
    controller.abort();
    await running?.catch(() => undefined);
    await offsets.close();
    await fixture.close();
  }
});

test('SQLite rejects concurrent owners of the same capture', async () => {
  const fixture = await databaseFixture();
  const offsets = new StoredOffsetStore();
  const otherOffsets = new StoredOffsetStore();
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(new Error('Capture timed out')), 8000);
  let running;
  try {
    running = workerFor(fixture.path, offsets, { async writeBatch() {} }, { snapshotMode: 'no_data' })
      .run({ signal: controller.signal });
    void running.catch(() => undefined);
    while (fixture.database.prepare(
      "SELECT COUNT(*) AS count FROM sqlite_master WHERE type = 'trigger' AND name GLOB '__debezium_cdc_*'",
    ).get().count === 0) {
      controller.signal.throwIfAborted();
      await delay(10);
    }
    await assert.rejects(workerFor(fixture.path, otherOffsets, { async writeBatch() {} }).run(), /already in use/);
  } finally {
    clearTimeout(timeout);
    controller.abort();
    await running?.catch(() => undefined);
    await offsets.close();
    await otherOffsets.close();
    await fixture.close();
  }
});

test('SQLite snapshots consistently and streams changes made during the snapshot', async () => {
  const fixture = await databaseFixture();
  const offsets = new StoredOffsetStore();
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
  const offsets = new StoredOffsetStore();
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
  const offsets = new StoredOffsetStore();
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

test('SQLite replays deletes and changed keys across an interrupted initial snapshot', { timeout: 10000 }, async () => {
  const f = await databaseFixture();
  const backing = new StoredOffsetStore();
  const periodic = () => new EngineOffsetCommitStore(backing, { performCommit: () => false });
  const live = new Set();
  const controller = new AbortController();
  const failure = new Error('sink interrupted');
  try {
    // Discard the buffered store just as a killed worker would.
    await assert.rejects(workerFor(f.path, periodic(), {
      async writeBatch(records) {
        for (const record of records) {
          if (operation(record) !== 'r') continue;
          live.add(record.key.get('id'));
          if (live.size === 2) throw failure;
        }
      },
    }).run(), failure);
    assert.equal((await backing.getOffset({ server: 'app' })).snapshot, 'true');
    f.database.exec("DELETE FROM items WHERE id = 1; UPDATE items SET id = 22 WHERE id = 2; DELETE FROM items WHERE id = 3; INSERT INTO items VALUES (3, 'again')");
    const received = [];
    await workerFor(f.path, periodic(), {
      async writeBatch(records) {
        for (const record of records) {
          const op = operation(record);
          if (op === 'schema' || op === 'tombstone') continue;
          const id = record.key.get('id');
          if (op === 'd') live.delete(id);
          else live.add(id);
          if (op !== 'r') {
            assert.equal((await backing.getOffset({ server: 'app' })).snapshot, 'last');
            received.push([op, id]);
          }
          if (op === 'c' && id === 3n) setImmediate(() => controller.abort());
        }
      },
    }).run({ signal: AbortSignal.any([controller.signal, AbortSignal.timeout(5000)]) });
    assert.deepEqual(received, [['d', 1n], ['d', 2n], ['c', 22n], ['d', 3n], ['c', 3n]]);
    assert.deepEqual(live, new Set([3n, 22n]));
  } finally {
    controller.abort();
    await backing.close();
    await f.close();
  }
});
