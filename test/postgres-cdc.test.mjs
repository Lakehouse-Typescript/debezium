import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import pg from 'pg';
import { EngineOffsetCommitStore, MemoryOffsetStore, PostgresSourceConnector, SourceWorker } from '../dist/index.js';
import { ConnectPostgresOffsetStore } from '../dist/postgres/connect-offset-store.js';
import { normalizePostgresOptions } from '../dist/postgres/config.js';
import { preparePublication } from '../dist/postgres/snapshot.js';
import { lsnToBigInt } from '../dist/postgres/protocol.js';
import { StoredOffsetStore } from '../scripts/fixtures/stored-offsets.mjs';

const host = process.env.DEBEZIUM_TEST_POSTGRES_HOST;
const connection = {
  host,
  port: Number(process.env.DEBEZIUM_TEST_POSTGRES_PORT ?? 5432),
  database: process.env.DEBEZIUM_TEST_POSTGRES_DATABASE ?? 'postgres',
  user: process.env.DEBEZIUM_TEST_POSTGRES_USER ?? 'postgres',
  ...(process.env.DEBEZIUM_TEST_POSTGRES_PASSWORD === undefined
    ? {} : { password: process.env.DEBEZIUM_TEST_POSTGRES_PASSWORD }),
};

async function waitFor(check, controller) {
  const deadline = Date.now() + 20_000;
  while (Date.now() < deadline) {
    if (controller.signal.aborted) throw controller.signal.reason;
    if (await check()) return;
    await delay(25);
  }
  throw new Error('Timed out waiting for PostgreSQL capture');
}

async function cleanupDatabase(admin, { slot, publication, schema }) {
  const deadline = Date.now() + 5000;
  while (true) {
    const result = await admin.query('SELECT active FROM pg_replication_slots WHERE slot_name = $1', [slot]);
    if (result.rows[0]?.active !== true) break;
    if (Date.now() >= deadline) throw new Error('Timed out waiting for the test replication slot to become idle');
    await delay(25);
  }
  const errors = [];
  for (const [sql, values] of [
    ['SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1', [slot]],
    [`DROP PUBLICATION IF EXISTS "${publication}"`],
    [`DROP SCHEMA IF EXISTS "${schema}" CASCADE`],
  ]) {
    try { await admin.query(sql, values); } catch (error) { errors.push(error); }
  }
  if (errors.length > 0) throw new AggregateError(errors, 'Could not remove PostgreSQL test objects');
}

function operation(record) {
  if (record.value === null) return 'tombstone';
  return record.valueSchema?.field('op') === undefined ? 'schema' : record.value.get('op');
}

test('constructs a PostgreSQL source connector with table filters', async () => {
  const checkpoints = new MemoryOffsetStore();
  const connector = new PostgresSourceConnector({
    connection: { database: 'app' }, slotName: 'app_slot', publicationName: 'app_publication',
    topicPrefix: 'app', pluginName: 'pgoutput', tableIncludeList: ['public\\.items'],
  }, checkpoints);
  assert.deepEqual(connector.options.tableIncludeList, ['public\\.items']);
  await connector.stop();
});

test('PostgreSQL snapshots, streams concurrent changes, and resumes from its checkpoint', { skip: !host }, async () => {
  const suffix = randomBytes(6).toString('hex');
  const schema = `dbz_test_${suffix}`;
  const slot = `dbz_slot_${suffix}`;
  const publication = `dbz_pub_${suffix},'quote`;
  const admin = new pg.Client({ ...connection, connectionTimeoutMillis: 5000 });
  const checkpoints = new MemoryOffsetStore();
  const offsets = new StoredOffsetStore();
  let controller;
  let running;
  const received = [];
  const options = {
    connection,
    slotName: slot,
    publicationName: publication,
    topicPrefix: 'test',
    pluginName: 'pgoutput',
    publicationAutoCreateMode: 'filtered',
    tableIncludeList: [`${schema}\\.items`],
    statusUpdateIntervalMs: 100,
  };
  async function start(writer) {
    controller = new AbortController();
    const worker = new SourceWorker({
      connector: new PostgresSourceConnector(options, checkpoints),
      config: { 'max.batch.size': '1' }, offsets, writer,
    });
    running = worker.run({ signal: controller.signal });
    void running.catch((error) => controller.abort(error));
  }
  async function stop() {
    controller?.abort();
    await running;
    running = undefined;
  }
  await admin.connect();
  try {
    await admin.query(`CREATE SCHEMA "${schema}"`);
    await admin.query(`CREATE TABLE "${schema}".items (id integer PRIMARY KEY, name text NOT NULL)`);
    await admin.query(`INSERT INTO "${schema}".items VALUES (1, 'one'), (2, 'two')`);
    let changed = false;
    await start({
      async writeBatch(records) {
        for (const record of records) {
          const op = operation(record);
          received.push({ op, record });
          if (op === 'r' && !changed) {
            changed = true;
            await admin.query(`
              BEGIN;
              UPDATE "${schema}".items SET name = 'updated' WHERE id = 1;
              INSERT INTO "${schema}".items VALUES (3, 'three');
              DELETE FROM "${schema}".items WHERE id = 2;
              COMMIT;
            `);
          }
        }
      },
    });
    await waitFor(async () => {
      const last = received.findLast(({ op }) => op === 'tombstone');
      const checkpoint = await checkpoints.load();
      return last !== undefined && checkpoint?.snapshotCompleted === true &&
        lsnToBigInt(checkpoint.lsn) >= last.record.sourceOffset.lsn;
    }, controller);
    await stop();
    assert.deepEqual(received.map(({ op }) => op), ['schema', 'r', 'r', 'u', 'c', 'd', 'tombstone']);
    assert.equal(received[1].record.value.get('after').get('name'), 'one');
    assert.equal(received[3].record.value.get('after').get('name'), 'updated');

    await admin.query(`INSERT INTO "${schema}".items VALUES (4, 'four')`);
    const resumed = [];
    await start({ async writeBatch(records) { resumed.push(...records); } });
    await waitFor(() => resumed.length > 0, controller);
    await stop();
    assert.deepEqual(resumed.map(operation), ['c']);
    assert.equal(resumed[0].key.get('id'), 4);
  } finally {
    controller?.abort();
    await running?.catch(() => undefined);
    try {
      await cleanupDatabase(admin, { slot, publication, schema });
    } finally {
      await admin.end();
      await offsets.close();
      await checkpoints.close();
    }
  }
});

test('PostgreSQL preserves publication column lists and row filters when adding tables', { skip: !host }, async (t) => {
  const suffix = randomBytes(6).toString('hex');
  const schema = `dbz_test_${suffix}`;
  const slot = `dbz_slot_${suffix}`;
  const publication = `dbz_pub_${suffix}`;
  const admin = new pg.Client({ ...connection, connectionTimeoutMillis: 5000 });
  await admin.connect();
  try {
    const version = await admin.query("SELECT current_setting('server_version_num')::int AS version");
    if (version.rows[0].version < 150000) return t.skip('Publication column lists require PostgreSQL 15 or newer');
    await admin.query(`CREATE SCHEMA "${schema}"`);
    await admin.query(`CREATE TABLE "${schema}".items (id integer PRIMARY KEY, name text, extra text)`);
    await admin.query(`CREATE TABLE "${schema}".other (id integer PRIMARY KEY)`);
    await admin.query(`CREATE PUBLICATION "${publication}" FOR TABLE "${schema}".items (id, name) WHERE (id > 1)`);
    await preparePublication(normalizePostgresOptions({
      connection, slotName: slot, publicationName: publication, topicPrefix: 'test',
      pluginName: 'pgoutput', publicationAutoCreateMode: 'filtered', tableIncludeList: [`${schema}\\..*`],
    }));
    const result = await admin.query(
      `SELECT tablename, to_json(attnames) AS columns, rowfilter
         FROM pg_publication_tables WHERE pubname = $1 ORDER BY tablename`, [publication],
    );
    assert.deepEqual(result.rows.map((row) => [row.tablename, row.columns]), [
      ['items', ['id', 'name']], ['other', ['id']],
    ]);
    assert.match(result.rows[0].rowfilter, /id > 1/);
  } finally {
    try { await cleanupDatabase(admin, { slot, publication, schema }); } finally { await admin.end(); }
  }
});

test('PostgreSQL replays a partially delivered transaction without advancing its checkpoint', { skip: !host }, async () => {
  const suffix = randomBytes(6).toString('hex');
  const schema = `dbz_test_${suffix}`;
  const slot = `dbz_slot_${suffix}`;
  const publication = `dbz_pub_${suffix}`;
  const options = {
    connection, slotName: slot, publicationName: publication, topicPrefix: 'test',
    pluginName: 'pgoutput', publicationAutoCreateMode: 'filtered',
    tableIncludeList: [`${schema}\\.items`], statusUpdateIntervalMs: 100,
  };
  const admin = new pg.Client({ ...connection, connectionTimeoutMillis: 5000 });
  const persisted = new StoredOffsetStore();
  const offsets = new EngineOffsetCommitStore(persisted, { performCommit: () => false });
  const checkpoints = new ConnectPostgresOffsetStore(offsets, normalizePostgresOptions(options), 'source-record-queue:test');
  let controller;
  let running;
  function start(writer) {
    controller = new AbortController();
    const worker = new SourceWorker({
      connector: new PostgresSourceConnector(options, checkpoints),
      config: { 'max.batch.size': '1' }, offsets, writer,
    });
    running = worker.run({ signal: controller.signal });
    void running.catch((error) => controller.abort(error));
  }
  await admin.connect();
  const timeout = setTimeout(() => controller?.abort(new Error('Capture timed out')), 20_000);
  try {
    await admin.query(`CREATE SCHEMA "${schema}"`);
    await admin.query(`CREATE TABLE "${schema}".items (id integer PRIMARY KEY)`);
    const failure = new Error('sink failed');
    const delivered = [];
    start({
      async writeBatch(records) {
        for (const record of records) {
          if (operation(record) !== 'c') continue;
          if (delivered.length === 1) throw failure;
          delivered.push(record.key.get('id'));
        }
      },
    });
    await waitFor(async () => (await checkpoints.load())?.snapshotCompleted === true, controller);
    const before = await checkpoints.load();
    await admin.query(`INSERT INTO "${schema}".items VALUES (1), (2)`);
    await assert.rejects(running, failure);
    running = undefined;
    assert.deepEqual(delivered, [1]);
    assert.equal((await checkpoints.load()).lsn, before.lsn);
    assert.equal((await persisted.getOffset({ server: 'test' })).__debezium_typescript.lsn, before.lsn);

    const replayed = [];
    start({ async writeBatch(records) { replayed.push(...records.map((record) => record.key.get('id'))); } });
    await waitFor(async () => replayed.length === 2 && (await checkpoints.load()).lsn !== before.lsn, controller);
    controller.abort();
    await running;
    running = undefined;
    assert.deepEqual(replayed, [1, 2]);
  } finally {
    clearTimeout(timeout);
    controller?.abort();
    await running?.catch(() => undefined);
    try {
      await cleanupDatabase(admin, { slot, publication, schema });
    } finally {
      await admin.end();
      await offsets.close();
      await persisted.close();
    }
  }
});
