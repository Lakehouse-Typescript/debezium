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
    assert.equal(all.some(e => e.op === 'c' && e.value.after.id === 2), false);
    assert.equal(all.findIndex(e => e.op === 'schema') + 1, all.findIndex(e => e.op === 'r'));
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

async function capture(f, received, options, body) {
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(new Error('timed out')), 8000);
  const running = f.worker({ async writeBatch(records) { received.push(...records); } }, options).run({ signal: controller.signal });
  void running.catch((error) => controller.abort(error));
  try {
    await body(controller.signal);
  } finally {
    clearTimeout(timeout);
    if (!controller.signal.aborted) controller.abort();
    await running;
  }
}

const plain = (struct) => struct === null ? null : Object.fromEntries(struct.schema.fields.map(({ name }) => [name, struct.get(name)]));
const rows = (records) => records.filter((record) => record.topic === 'app.items');

test('SQLite no_data reconciles a schema change before the first saved offset', async (t) => {
  const f = await fixture();
  t.after(() => f.close());
  const options = { snapshotMode: 'no_data' };
  const records = [];
  await capture(f, records, options, async (signal) => {
    await until(() => f.database.prepare(
      "SELECT count(*) n FROM sqlite_master WHERE type='trigger' AND name GLOB '__debezium_cdc_*'",
    ).get().n === 3, signal);
  });
  assert.deepEqual(records, []);
  assert.equal(await f.offsets.getOffset({ server: 'app' }), null);
  f.database.exec(`
    INSERT INTO items VALUES (2, 'before');
    ALTER TABLE items ADD COLUMN label TEXT DEFAULT 'default';
    INSERT INTO items VALUES (3, 'after', 'new');
  `);
  await assert.rejects(f.worker({ async writeBatch() {} }, { ...options, schemaChangeMode: 'fail' }).run({
    signal: AbortSignal.timeout(5000),
  }), /schema changed while stopped/);
  await capture(f, records, options, async (signal) => {
    await until(() => rows(records).length === 4, signal);
  });
  assert.deepEqual(records.map(record => event(record).op), ['c', 'schema', 'r', 'r', 'r']);
  assert.deepEqual(rows(records).map(record => event(record).value.after), [
    { id: 2, name: 'before' },
    { id: 1, name: 'one', label: 'default' },
    { id: 2, name: 'before', label: 'default' },
    { id: 3, name: 'after', label: 'new' },
  ]);
});

test('SQLite discovers an ordinary table named pragma_table_list', async () => {
  const f = await fixture();
  try {
    f.database.exec('CREATE TABLE pragma_table_list (id INTEGER PRIMARY KEY); INSERT INTO pragma_table_list VALUES (9)');
    const received = [];
    await f.worker({ async writeBatch(records) { received.push(...records.map(event)); } },
      { snapshotMode: 'initial_only' }).run();
    assert.deepEqual(received.filter(e => e.op === 'r').map(e => [e.topic, e.value.after.id]),
      [['app.items', 1], ['app.pragma_table_list', 9]]);
  } finally {
    await f.close();
  }
});

test('SQLite captures ordinary tables alongside FTS indexes across DDL and restart', { timeout: 10000 }, async (t) => {
  const f = await fixture();
  try {
    if (!f.database.prepare("SELECT 1 FROM pragma_module_list WHERE name = 'fts5'").get()) {
      return t.skip('This SQLite build omits FTS5');
    }
    f.database.exec(`
      CREATE VIRTUAL TABLE search USING fts5(title);
      INSERT INTO search VALUES ('indexed');
      CREATE TABLE orders_data (id INTEGER PRIMARY KEY) WITHOUT ROWID;
      INSERT INTO orders_data VALUES (7);
    `);
    const first = [];
    await capture(f, first, { schemaChangeMode: 'fail' }, async (signal) => {
      await until(() => first.some(record => record.topic === 'app.orders_data'), signal);
      f.database.exec(`
        CREATE VIRTUAL TABLE notes USING fts5(body);
        INSERT INTO notes VALUES ('new');
        UPDATE items SET name = 'updated' WHERE id = 1;
      `);
      await until(async () => (await f.offsets.getOffset({ server: 'app' }))?.change_id === 1n, signal);
    });
    assert.deepEqual(first.map(record => record.topic), ['app', 'app', 'app.items', 'app.orders_data', 'app.items']);
    assert.equal(first.at(-1).value.get('after').get('name'), 'updated');
    const captured = f.database.prepare(
      "SELECT tbl_name AS name FROM sqlite_master WHERE type='trigger' AND name GLOB '__debezium_cdc_*' ORDER BY name",
    ).all();
    assert.deepEqual(captured.map(row => row.name), ['items', 'items', 'items', 'orders_data', 'orders_data', 'orders_data']);

    f.database.exec("DROP TABLE search; INSERT INTO items VALUES (2, 'two')");
    const resumed = [];
    await capture(f, resumed, { schemaChangeMode: 'fail' }, async (signal) => {
      await until(() => rows(resumed).length > 0, signal);
    });
    assert.deepEqual(resumed.map(record => [record.topic, record.value.get('op'), record.key.get('id')]),
      [['app.items', 'c', 2n]]);
  } finally {
    await f.close();
  }
});

test('SQLite key changes end the old row and start a new one', { timeout: 10000 }, async () => {
  const f = await fixture();
  const received = [];
  try {
    await capture(f, received, {}, async (signal) => {
      await until(() => rows(received).length === 1, signal);
      f.database.exec("UPDATE items SET id = 7 WHERE id = 1; UPDATE items SET name = 'seven' WHERE id = 7");
      await until(() => rows(received).length === 5, signal);
    });
    assert.deepEqual(rows(received).slice(1).map((record) => [record.value?.get('op') ?? 'tombstone', plain(record.key), record.headers.map(({ key, value }) => [key, plain(value)])]), [
      ['d', { id: 1n }, [['__debezium.newkey', { id: 7n }]]],
      ['tombstone', { id: 1n }, [['__debezium.newkey', { id: 7n }]]],
      ['c', { id: 7n }, [['__debezium.oldkey', { id: 1n }]]],
      ['u', { id: 7n }, []],
    ]);
  } finally {
    await f.close();
  }
});

test('SQLite announces defaults only for columns that cannot hold NULL', { timeout: 10000 }, async () => {
  const f = await fixture();
  f.database.exec("CREATE TABLE defaults (id INTEGER PRIMARY KEY, maybe TEXT DEFAULT 'x', always TEXT NOT NULL DEFAULT 'y'); INSERT INTO defaults VALUES (1, NULL, 'z')");
  const received = [];
  try {
    await capture(f, received, { tableIncludeList: ['defaults'] }, async (signal) => {
      await until(() => received.some((record) => record.topic === 'app.defaults'), signal);
    });
    const record = received.find(({ topic }) => topic === 'app.defaults');
    const row = record.valueSchema.field('after').schema;
    assert.equal(row.field('maybe').schema.hasDefaultValue, false);
    assert.equal(row.field('always').schema.defaultValue, 'y');
    assert.equal(record.value.get('after').get('maybe'), null);
  } finally {
    await f.close();
  }
});

test('SQLite refuses an offset from a newer copy of the database', { timeout: 10000 }, async () => {
  const f = await fixture();
  const received = [];
  try {
    await capture(f, received, {}, async (signal) => {
      await until(() => rows(received).length === 1, signal);
      f.database.exec("INSERT INTO items VALUES (2, 'two'), (3, 'three')");
      await until(() => rows(received).length === 3, signal);
    });
    // What a restored backup looks like: the log ends before the checkpoint.
    const { log } = f.database.prepare("SELECT name AS log FROM sqlite_master WHERE type = 'table' AND name GLOB '_debezium_cdc_log_*'").get();
    f.database.exec(`DELETE FROM "${log}"; DELETE FROM sqlite_sequence WHERE name = '${log}'; UPDATE items SET name = 'restored' WHERE id = 1`);
    await assert.rejects(capture(f, received, {}, (signal) => until(() => false, signal)), /restored from a backup/);
    await capture(f, received, { snapshotMode: 'always' }, async (signal) => {
      await until(() => rows(received).length === 6, signal);
    });
    assert.deepEqual(rows(received).slice(3).map((record) => record.value.get('op')), ['r', 'r', 'r']);
  } finally {
    await f.close();
  }
});

test('SQLite columns can be dropped together with the capture triggers', { timeout: 10000 }, async () => {
  const f = await fixture();
  const received = [];
  try {
    await capture(f, received, {}, async (signal) => {
      await until(() => rows(received).length === 1, signal);
      assert.throws(() => f.database.exec('ALTER TABLE items DROP COLUMN name'), /trigger/);
      const triggers = f.database.prepare("SELECT name FROM sqlite_master WHERE type = 'trigger' AND name GLOB '__debezium_cdc_*'").all();
      f.database.exec(`BEGIN; ${triggers.map(({ name }) => `DROP TRIGGER "${name}";`).join('')} ALTER TABLE items DROP COLUMN name; COMMIT`);
      await until(() => rows(received).length === 2, signal);
      f.database.exec('INSERT INTO items VALUES (2)');
      await until(() => rows(received).length === 3, signal);
    });
    assert.deepEqual(rows(received).slice(1).map((record) => [record.value.get('op'), plain(record.value.get('after'))]), [
      ['r', { id: 1n }], ['c', { id: 2n }],
    ]);
  } finally {
    await f.close();
  }
});

test('an insert in the same transaction as ADD COLUMN first arrives with its full schema', { timeout: 10000 }, async () => {
  const f = await fixture();
  const received = [];
  try {
    await capture(f, received, {}, async (signal) => {
      await until(() => rows(received).length === 1, signal);
      f.database.exec("BEGIN; INSERT INTO items VALUES(2,'before'); ALTER TABLE items ADD COLUMN note TEXT; " +
        "INSERT INTO items VALUES(3,'after','kept'); COMMIT");
      await until(() => rows(received).some(r => r.value.get('op') === 'r' && plain(r.value.get('after')).id === 3n), signal);
    });
    const events = received.map(event);
    assert.ok(events.some(e => e.op === 'c' && e.value.after.id === 2));
    const added = events.filter(e => e.value?.after?.id === 3);
    assert.deepEqual(added.map(e => [e.op, e.value.after.note]), [['r', 'kept']]);
    assert.deepEqual(events.map(e => e.op), ['schema', 'r', 'c', 'schema', 'r', 'r', 'r']);
  } finally { await f.close(); }
});
