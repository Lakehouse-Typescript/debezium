import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import mysql from 'mysql2/promise';
import { MemorySchemaHistoryStore, MySqlSourceConnector, SourceWorker } from '../dist/index.js';
import { StoredOffsetStore } from '../scripts/fixtures/stored-offsets.mjs';

const host = process.env.DEBEZIUM_TEST_MYSQL_HOST;
const connection = {
  host,
  port: Number(process.env.DEBEZIUM_TEST_MYSQL_PORT ?? 3306),
  user: process.env.DEBEZIUM_TEST_MYSQL_USER ?? 'root',
  password: process.env.DEBEZIUM_TEST_MYSQL_PASSWORD ?? '',
};

function operation(record) {
  if (record.value === null) return 'tombstone';
  return record.valueSchema?.field('op') === undefined ? 'schema' : record.value.get('op');
}

async function waitFor(check, controller) {
  const deadline = Date.now() + 20_000;
  while (Date.now() < deadline) {
    if (controller.signal.aborted) throw controller.signal.reason;
    if (await check()) return;
    await delay(25);
  }
  throw new Error('Timed out waiting for MySQL capture');
}

test('MySQL snapshots, streams concurrent changes, and resumes from its checkpoint', { skip: !host }, async () => {
  const database = `dbz_test_${randomBytes(6).toString('hex')}`;
  const admin = await mysql.createConnection({ ...connection, ssl: { rejectUnauthorized: false } });
  const offsets = new StoredOffsetStore();
  const schemaHistoryStore = new MemorySchemaHistoryStore();
  const options = {
    connection: { ...connection, database }, serverId: 54001, topicPrefix: 'test',
    tableIncludeList: [`${database}[.]items`], includeSchemaChanges: false, schemaHistoryStore,
  };
  let controller;
  let running;
  const received = [];
  function start(writer) {
    controller = new AbortController();
    const worker = new SourceWorker({
      connector: new MySqlSourceConnector(options), config: { 'max.batch.size': '1' }, offsets, writer,
    });
    running = worker.run({ signal: controller.signal });
    void running.catch((error) => controller.abort(error));
  }
  async function stop() {
    controller.abort();
    await running;
    running = undefined;
  }
  try {
    await admin.query(`CREATE DATABASE \`${database}\``);
    await admin.query(`CREATE TABLE \`${database}\`.items (id INTEGER PRIMARY KEY, name TEXT NOT NULL)`);
    await admin.query(`INSERT INTO \`${database}\`.items VALUES (1, 'one'), (2, 'two')`);
    let changed = false;
    start({
      async writeBatch(records) {
        for (const record of records) {
          const op = operation(record);
          received.push({ op, record });
          if (op === 'r' && !changed) {
            changed = true;
            await admin.beginTransaction();
            try {
              await admin.query(`UPDATE \`${database}\`.items SET name = 'updated' WHERE id = 1`);
              await admin.query(`INSERT INTO \`${database}\`.items VALUES (3, 'three')`);
              await admin.query(`DELETE FROM \`${database}\`.items WHERE id = 2`);
              await admin.commit();
            } catch (error) {
              await admin.rollback();
              throw error;
            }
          }
        }
      },
    });
    await waitFor(async () => {
      const last = received.findLast(({ op }) => op === 'tombstone');
      const checkpoint = await offsets.getOffset({ server: 'test' });
      return last !== undefined && checkpoint !== null && checkpoint.snapshot === undefined &&
        checkpoint.pos >= last.record.sourceOffset.pos;
    }, controller);
    await stop();
    assert.deepEqual(received.map(({ op }) => op), ['r', 'r', 'u', 'c', 'd', 'tombstone']);
    assert.equal(received[0].record.value.get('after').get('name'), 'one');
    assert.equal(received[2].record.value.get('after').get('name'), 'updated');

    await admin.query(`INSERT INTO \`${database}\`.items VALUES (4, 'four')`);
    const resumed = [];
    start({ async writeBatch(records) { resumed.push(...records); } });
    await waitFor(() => resumed.length > 0, controller);
    await stop();
    assert.deepEqual(resumed.map(operation), ['c']);
    assert.equal(resumed[0].key.get('id'), 4);
  } finally {
    controller?.abort();
    await running?.catch(() => undefined);
    try { await admin.query(`DROP DATABASE IF EXISTS \`${database}\``); } finally {
      await admin.end();
      await offsets.close();
    }
  }
});

test('MySQL replays a transaction when delivery stops partway through', { skip: !host }, async () => {
  const database = `dbz_test_${randomBytes(6).toString('hex')}`;
  const admin = await mysql.createConnection({ ...connection, ssl: { rejectUnauthorized: false } });
  const offsets = new StoredOffsetStore();
  const schemaHistoryStore = new MemorySchemaHistoryStore();
  const options = {
    connection: { ...connection, database }, serverId: 54001, topicPrefix: 'test',
    tableIncludeList: [`${database}[.]items`], includeSchemaChanges: false, schemaHistoryStore,
  };
  let controller;
  let running;
  function start(writer) {
    controller = new AbortController();
    const worker = new SourceWorker({
      connector: new MySqlSourceConnector(options), config: { 'max.batch.size': '1' }, offsets, writer,
    });
    running = worker.run({ signal: controller.signal });
    void running.catch((error) => controller.abort(error));
  }
  const timeout = setTimeout(() => controller?.abort(new Error('Capture timed out')), 30_000);
  try {
    await admin.query(`CREATE DATABASE \`${database}\``);
    await admin.query(`CREATE TABLE \`${database}\`.items (id INTEGER PRIMARY KEY)`);
    await admin.query(`INSERT INTO \`${database}\`.items VALUES (0)`);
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
    await waitFor(async () => (await offsets.getOffset({ server: 'test' }))?.snapshot === 'last', controller);
    const before = await offsets.getOffset({ server: 'test' });
    await admin.query(`INSERT INTO \`${database}\`.items VALUES (1), (2)`);
    await assert.rejects(running, failure);
    running = undefined;
    assert.deepEqual(delivered, [1]);
    assert.deepEqual(await offsets.getOffset({ server: 'test' }), before);

    const replayed = [];
    start({ async writeBatch(records) { replayed.push(...records.map((record) => record.key.get('id'))); } });
    await waitFor(() => replayed.length === 2, controller);
    controller.abort();
    await running;
    running = undefined;
    assert.deepEqual(replayed, [1, 2]);
  } finally {
    clearTimeout(timeout);
    controller?.abort();
    await running?.catch(() => undefined);
    try { await admin.query(`DROP DATABASE IF EXISTS \`${database}\``); } finally {
      await admin.end();
      await offsets.close();
    }
  }
});

test('MySQL preserves edge values and key changes across a binlog reconnect', { skip: !host }, async () => {
  const database = `dbz_test_${randomBytes(6).toString('hex')}`;
  const admin = await mysql.createConnection({ ...connection, ssl: { rejectUnauthorized: false } });
  const offsets = new StoredOffsetStore();
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(new Error('Capture timed out')), 30_000);
  const received = [];
  let running;
  try {
    await admin.query("SET SESSION sql_mode = ''");
    await admin.query(`CREATE DATABASE \`${database}\``);
    await admin.query(`CREATE TABLE \`${database}\`.items (
      id INT PRIMARY KEY, flag TINYINT(1), day DATE, required_day DATE NOT NULL,
      stamp DATETIME(6), duration TIME(6), body LONGTEXT, data LONGBLOB
    )`);
    await admin.query(`INSERT INTO \`${database}\`.items VALUES
      (1, 2, '0000-00-00', '0000-00-00', '0000-00-00 00:00:00', '-25:12:13.456789', 'hello', X'0102')`);
    const worker = new SourceWorker({
      connector: new MySqlSourceConnector({
        connection: { ...connection, database }, serverId: 54002, topicPrefix: 'test',
        tableIncludeList: [`${database}[.]items`], includeSchemaChanges: false,
        schemaHistoryStore: new MemorySchemaHistoryStore(),
        reconnect: { initialDelayMs: 10, maxDelayMs: 50, maxRetries: 10 },
      }),
      config: { 'max.batch.size': '1' }, offsets,
      writer: { async writeBatch(records) { received.push(...records); } },
    });
    running = worker.run({ signal: controller.signal });
    void running.catch((error) => controller.abort(error));
    await waitFor(async () => (await offsets.getOffset({ server: 'test' }))?.snapshot === 'last', controller);
    const snapshot = received.find((record) => operation(record) === 'r').value.get('after');
    assert.equal(snapshot.get('flag'), 2);
    assert.equal(snapshot.get('day'), null);
    assert.equal(snapshot.get('required_day'), 0);
    assert.equal(snapshot.get('stamp'), null);
    assert.equal(snapshot.get('duration'), -90733456789n);
    assert.equal(snapshot.get('body'), 'hello');
    assert.deepEqual(snapshot.get('data'), Buffer.from([1, 2]));

    await admin.query(`UPDATE \`${database}\`.items SET id = 2 WHERE id = 1`);
    await waitFor(() => received.some((record) => operation(record) === 'c'), controller);
    assert.deepEqual(received.map(operation).slice(-3), ['d', 'tombstone', 'c']);
    assert.equal(received.at(-3).key.get('id'), 1);
    assert.equal(received.at(-1).key.get('id'), 2);

    const [processes] = await admin.query('SHOW PROCESSLIST');
    const dump = processes.find((process) => process.db === database && process.Command.startsWith('Binlog Dump'));
    assert.ok(dump, 'binlog connection is present');
    await admin.query(`KILL CONNECTION ${Number(dump.Id)}`);
    await admin.query(`INSERT INTO \`${database}\`.items VALUES
      (3, -2, '0000-00-00', '0000-00-00', '0000-00-00 00:00:00', '-25:12:13.456789', 'after', X'03')`);
    await waitFor(() => received.some((record) =>
      operation(record) === 'c' && record.key.get('id') === 3), controller);
    const after = received.findLast((record) => operation(record) === 'c').value.get('after');
    assert.equal(after.get('flag'), -2);
    assert.equal(after.get('day'), null);
    assert.equal(after.get('required_day'), 0);
    assert.equal(after.get('stamp'), null);
    assert.equal(after.get('duration'), -90733456789n);
    controller.abort();
    await running;
    running = undefined;
  } finally {
    clearTimeout(timeout);
    controller.abort();
    await running?.catch(() => undefined);
    try { await admin.query(`DROP DATABASE IF EXISTS \`${database}\``); } finally {
      await admin.end();
      await offsets.close();
    }
  }
});
