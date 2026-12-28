import assert from 'node:assert/strict';
import { copyFile, mkdtemp, rename, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import { SourceWorker, SqliteSourceConnector } from '../dist/index.js';
import { StoredOffsetStore } from '../scripts/fixtures/stored-offsets.mjs';

const partition = { server: 'sales' };

async function fixture(t, options = {}, onRecord) {
  const root = await mkdtemp(join(tmpdir(), 'sqlite-continuity-'));
  const path = join(root, 'source.db');
  const offsets = new StoredOffsetStore();
  const events = [];
  let db = new DatabaseSync(path);
  t.after(async () => {
    db.close();
    await offsets.close();
    await rm(root, { recursive: true, force: true });
  });
  db.exec("CREATE TABLE orders (id TEXT PRIMARY KEY, note TEXT); INSERT INTO orders VALUES ('a', 'first')");
  async function capture(snapshotMode, count = 0, threshold = 1) {
    const controller = new AbortController();
    const end = events.length + count;
    await new SourceWorker({
      connector: new SqliteSourceConnector({
        databaseFilePath: path, topicPrefix: 'sales', pollIntervalMs: 5, snapshotMode,
        logCompactionThreshold: threshold, ...options,
      }),
      config: {}, offsets,
      writer: {
        async writeBatch(records) {
          for (const record of records) {
            if (!record.valueSchema?.field('op')) continue;
            onRecord?.(db, record);
            events.push([record.value.get('op'), record.key.get('id'), record.value.get('after')?.get('note')]);
          }
          if (count > 0 && events.length >= end) setImmediate(() => controller.abort());
        },
      },
    }).run({ signal: AbortSignal.any([controller.signal, AbortSignal.timeout(5000)]) });
    if (count) assert.equal(events.length, end);
  }
  return {
    events, offsets, capture, get db() { return db; },
    async backup() {
      db.close();
      await copyFile(path, path + '.backup');
      db = new DatabaseSync(path);
    },
    async restore() {
      db.close();
      await rename(path + '.backup', path);
      db = new DatabaseSync(path);
    },
  };
}

test('SQLite snapshot and streaming events preserve text keys and values containing NUL', async (t) => {
  const f = await fixture(t);
  const key = 'a\0🚚';
  f.db.prepare('INSERT INTO orders VALUES (?, ?)').run(key, 'east\0west');
  await f.capture('initial_only');
  f.db.prepare('UPDATE orders SET note=? WHERE id=?').run('north\0south', key);
  await f.capture('initial', 1);
  assert.deepEqual(f.events, [['r', 'a', 'first'], ['r', key, 'east\0west'], ['u', key, 'north\0south']]);
});

test('SQLite detects a stale offset after compaction and a matching restart follows the next row', async (t) => {
  const f = await fixture(t);
  await f.capture('initial_only');
  const stale = await f.offsets.getOffset(partition);
  f.db.exec("INSERT INTO orders VALUES ('b','second')");
  await f.capture('initial', 1);
  const latest = await f.offsets.getOffset(partition);
  f.db.exec("INSERT INTO orders VALUES ('c','third')");
  await f.offsets.replaceOffsets([{ partition, offset: stale }]);
  await assert.rejects(f.capture('initial', 1), /compacted.*snapshotMode=always/);
  assert.equal(f.events.length, 2);
  await f.offsets.replaceOffsets([{ partition, offset: latest }]);
  await f.capture('initial', 1);
  assert.deepEqual(f.events.at(-1), ['c', 'c', 'third']);
});

for (const threshold of [1, 100]) {
  test('SQLite rejects a copied database that reused a delivered ID, threshold=' + threshold, async (t) => {
    const f = await fixture(t);
    await f.capture('initial_only');
    await f.backup();
    f.db.exec("INSERT INTO orders VALUES ('b','second'), ('same','identical')");
    await f.capture('initial', 2, threshold);
    await f.restore();
    f.db.exec("INSERT INTO orders VALUES ('c','third'), ('same','identical'), ('d','fourth')");
    await assert.rejects(f.capture('initial', 1, threshold), /history.*snapshotMode=always/);
    assert.equal(f.events.length, 3);
    await f.capture('always', 4, threshold);
    assert.deepEqual(f.events.slice(3).map(([, key]) => key), ['a', 'c', 'same', 'd']);
    f.db.exec("INSERT INTO orders VALUES ('e','fifth')");
    await f.capture('initial', 1, threshold);
    assert.deepEqual(f.events.at(-1), ['c', 'e', 'fifth']);
  });
}

test('a pre-token database upgrades on a fresh snapshot and preserves future change identities', async (t) => {
  const f = await fixture(t);
  await f.capture('initial_only');
  f.db.exec("INSERT INTO orders VALUES ('b','queued')");
  const { log_table: log } = f.db.prepare('SELECT log_table FROM _debezium_cdc_capture_state').get();
  f.db.exec(`ALTER TABLE "${log}" DROP COLUMN change_token;
    ALTER TABLE _debezium_cdc_capture_state DROP COLUMN compacted_token;
    ALTER TABLE _debezium_cdc_capture_state DROP COLUMN compacted_id`);
  await f.offsets.replaceOffsets([{ partition, offset: { change_id: 0n, snapshot: 'last' } }]);
  await assert.rejects(f.capture('initial', 1), /history.*snapshotMode=always/);
  assert.equal(f.events.length, 1);
  await f.capture('always', 2);
  const initial = await f.offsets.getOffset(partition);
  assert.equal(initial.change_id, 1n);
  assert.match(initial.change_token, /^[0-9A-F]{32}$/);
  f.db.exec("INSERT INTO orders VALUES ('c','new')");
  await f.capture('initial', 1);
  const next = await f.offsets.getOffset(partition);
  assert.equal(next.change_id, 2n);
  assert.match(next.change_token, /^[0-9A-F]{32}$/);
  assert.notEqual(next.change_token, initial.change_token);
  await f.capture('always', 3);
  const resnapshot = await f.offsets.getOffset(partition);
  assert.equal(resnapshot.change_id, next.change_id);
  assert.equal(resnapshot.change_token, next.change_token);
  assert.equal(resnapshot.snapshot, 'last');
});

test('a failed SQLite log delete rolls back the compacted boundary and a retry drains only new rows', async (t) => {
  const f = await fixture(t);
  await f.capture('initial_only');
  const { log_table: log } = f.db.prepare('SELECT log_table FROM _debezium_cdc_capture_state').get();
  f.db.exec(`CREATE TRIGGER hold_log BEFORE DELETE ON "${log}" BEGIN SELECT RAISE(ABORT,'hold log'); END;
    INSERT INTO orders VALUES ('b','second')`);
  await assert.rejects(f.capture('initial', 1), /hold log/);
  const position = f.db.prepare('SELECT compacted_id, compacted_token FROM _debezium_cdc_capture_state');
  assert.equal(position.get().compacted_id, 0);
  assert.equal(f.db.prepare('SELECT count(*) n FROM "' + log + '"').get().n, 1);
  f.db.exec("DROP TRIGGER hold_log; INSERT INTO orders VALUES ('c','third')");
  await f.capture('initial', 1);
  assert.deepEqual(f.events.map(([, key]) => key), ['a', 'b', 'c']);
  assert.equal(position.get().compacted_id, 2);
  assert.equal(position.get().compacted_token, (await f.offsets.getOffset(partition)).change_token);
});

test('a valid older offset can still replay retained changes before compaction', async (t) => {
  const f = await fixture(t);
  await f.capture('initial_only');
  f.db.exec("INSERT INTO orders VALUES ('b','second')");
  await f.capture('initial', 1, 100);
  const saved = await f.offsets.getOffset(partition);
  f.db.exec("INSERT INTO orders VALUES ('c','third')");
  await f.capture('initial', 1, 100);
  await f.offsets.replaceOffsets([{ partition, offset: saved }]);
  await f.capture('initial', 1);
  assert.deepEqual(f.events.map(([, key]) => key), ['a', 'b', 'c', 'c']);
});

test('adopting a legacy log resumes at its compacted boundary and rejects older offsets', async (t) => {
  const f = await fixture(t, { adoptLegacyLog: true });
  f.db.exec(`CREATE TABLE _debezium_cdc_log (
      change_id INTEGER PRIMARY KEY AUTOINCREMENT, table_name TEXT NOT NULL,
      operation TEXT NOT NULL, old_row_data TEXT, new_row_data TEXT, committed_at INTEGER NOT NULL
    );
    INSERT INTO _debezium_cdc_log VALUES
      (1, 'orders', 'c', NULL, '{"id":"a","note":"first"}', 1700000000000),
      (2, 'orders', 'c', NULL, '{"id":"b","note":"second"}', 1700000000001),
      (3, 'orders', 'c', NULL, '{"id":"c","note":"third"}', 1700000000002);
    DELETE FROM _debezium_cdc_log WHERE change_id <= 2`);
  await f.offsets.commit(partition, { change_id: 0n, snapshot: 'false' });
  await assert.rejects(f.capture('initial', 1), /compacted.*snapshotMode=always/);
  assert.equal(f.events.length, 0);
  await f.offsets.commit(partition, { change_id: 2n, snapshot: 'false' });
  await f.capture('initial', 1);
  assert.deepEqual(f.events, [['c', 'c', 'third']]);
  assert.match((await f.offsets.getOffset(partition)).change_token, /^[0-9A-F]{32}$/);
});

test('SQLite finishes compaction before reconciling concurrent schema changes', async (t) => {
  const f = await fixture(t, { cdcLogBatchSize: 1 }, (db, record) => {
    if (record.value.get('op') === 'c' && record.key.get('id') === 'b') {
      db.exec("ALTER TABLE orders ADD COLUMN tag TEXT; INSERT INTO orders VALUES ('c','third','new')");
    }
  });
  await f.capture('initial_only');
  f.db.exec("INSERT INTO orders VALUES ('b','second')");
  f.offsets.flush = async () => {
    await Promise.resolve();
    await Promise.resolve();
  };
  await f.capture('initial', 4);
  assert.deepEqual(f.events.slice(1).map(([op, id]) => [op, id]), [['c', 'b'], ['r', 'a'], ['r', 'b'], ['r', 'c']]);
});

test('a migrated log restores its token trigger without replacing an acknowledged identity', async (t) => {
  const f = await fixture(t);
  await f.capture('initial_only');
  const { log_table: log } = f.db.prepare('SELECT log_table FROM _debezium_cdc_capture_state').get();
  f.db.exec(`ALTER TABLE "${log}" DROP COLUMN change_token;
    INSERT INTO orders VALUES ('b','second')`);
  await f.capture('always', 2, 100);
  const saved = await f.offsets.getOffset(partition);
  f.db.exec(`DROP TRIGGER "${log}_assign_token"; INSERT INTO orders VALUES ('c','third')`);
  await f.capture('initial', 1, 100);
  f.db.exec("INSERT INTO orders VALUES ('d','fourth')");
  await f.capture('initial', 1, 100);
  assert.deepEqual(f.events.slice(-2), [['c', 'c', 'third'], ['c', 'd', 'fourth']]);
  const rows = f.db.prepare(`SELECT change_token FROM "${log}" ORDER BY change_id`).all();
  assert.equal(rows[0].change_token, saved.change_token);
  assert.equal(new Set(rows.map(row => row.change_token)).size, 3);
  for (const row of rows) assert.match(row.change_token, /^[0-9A-F]{32}$/);
});
