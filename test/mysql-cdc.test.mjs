import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import mysql from 'mysql2/promise';
import { MemorySchemaHistoryStore, MemorySourceOffsetStore, MySqlSourceConnector, SourceWorker } from '../dist/index.js';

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
  const admin = await mysql.createConnection(connection);
  const offsets = new MemorySourceOffsetStore();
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
  const admin = await mysql.createConnection(connection);
  const offsets = new MemorySourceOffsetStore();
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
