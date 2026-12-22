import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import pg from 'pg';
import { JsonConverter, MemoryOffsetStore, MemorySourceOffsetStore, PostgresSourceConnector, SourceWorker } from '../dist/index.js';

const host = process.env.DEBEZIUM_TEST_POSTGRES_HOST;
const connection = {
  host,
  port: Number(process.env.DEBEZIUM_TEST_POSTGRES_PORT ?? 5432),
  database: process.env.DEBEZIUM_TEST_POSTGRES_DATABASE ?? 'postgres',
  user: process.env.DEBEZIUM_TEST_POSTGRES_USER ?? 'postgres',
  ...(process.env.DEBEZIUM_TEST_POSTGRES_PASSWORD === undefined
    ? {} : { password: process.env.DEBEZIUM_TEST_POSTGRES_PASSWORD }),
};

test('PostgreSQL preserves edge values and reconnects after a metadata connection drops', { skip: !host }, async () => {
  const suffix = randomBytes(6).toString('hex');
  const schema = 'review_' + suffix, slot = 'slot_' + suffix, publication = 'pub_' + suffix;
  const applicationName = 'capture_' + suffix;
  const admin = new pg.Client(connection);
  const checkpoints = new MemoryOffsetStore();
  const offsets = new MemorySourceOffsetStore();
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(new Error('Capture timed out')), 30_000);
  const received = [];
  let running;
  async function until(check) {
    const deadline = Date.now() + 25_000;
    while (Date.now() < deadline) {
      controller.signal.throwIfAborted();
      const result = await check();
      if (result) return result;
      await delay(25);
    }
    throw new Error('Timed out waiting for PostgreSQL capture');
  }
  await admin.connect();
  try {
    await admin.query(`CREATE SCHEMA "${schema}"`);
    await admin.query(`CREATE TABLE "${schema}".items (
      id integer PRIMARY KEY, stamp timestamp(6), zoned timestamptz(5), daytime time(4),
      fixed bit(5), varying varbit(7), real_value real, double_value double precision, matrix integer[][], location point
    )`);
    await admin.query(`INSERT INTO "${schema}".items VALUES
      (1, '2020-01-01 00:00:00.123456', '2020-01-01 00:00:00.12345+00',
       '12:34:56.1234', B'10101', B'1', 'NaN', 'Infinity', '{{1,2},{3,4}}', point(1.25, -2.5))`);
    const connector = new PostgresSourceConnector({
      connection: { ...connection, applicationName }, slotName: slot, publicationName: publication,
      topicPrefix: 'test', pluginName: 'pgoutput', publicationAutoCreateMode: 'filtered', tableIncludeList: [schema + '\\.items'],
      reconnect: { initialDelayMs: 10, maxDelayMs: 50, maxRetries: 10 },
    }, checkpoints);
    const worker = new SourceWorker({
      connector, config: { 'max.batch.size': '1' }, offsets,
      writer: { async writeBatch(records) { received.push(...records); } },
    });
    running = worker.run({ signal: controller.signal });
    void running.catch((error) => controller.abort(error));
    const operation = (record) => record.valueSchema?.field('op') === undefined ? 'schema' : record.value.get('op');
    await until(async () => (await checkpoints.load())?.snapshotCompleted === true &&
      received.some((record) => operation(record) === 'r'));
    const snapshot = received.find((record) => operation(record) === 'r').value.get('after');
    assert.equal(snapshot.get('stamp'), 1577836800123456n);
    assert.equal(snapshot.get('zoned'), '2020-01-01T00:00:00.12345Z');
    assert.equal(snapshot.get('daytime'), 45296123400n);
    assert.deepEqual(snapshot.get('fixed'), Buffer.from([21]));
    assert.deepEqual(snapshot.get('varying'), Buffer.from([1]));
    assert.ok(Number.isNaN(snapshot.get('real_value')));
    assert.equal(snapshot.get('double_value'), Infinity);
    assert.deepEqual(snapshot.get('matrix'), [[1, 2], [3, 4]]);
    assert.equal(snapshot.get('location').get('x'), 1.25);
    assert.equal(snapshot.get('location').get('y'), -2.5);
    const snapshotRecord = received.find((record) => operation(record) === 'r');
    const encoded = new JsonConverter().fromConnectData(snapshotRecord.topic, snapshotRecord.valueSchema, snapshotRecord.value);
    const afterSchema = JSON.parse(Buffer.from(encoded).toString()).schema.fields.find((field) => field.field === 'after');
    const pointSchema = afterSchema.fields.find((field) => field.field === 'location');
    assert.equal(pointSchema.fields.find((field) => field.field === 'x').type, 'double');

    const metadata = await until(async () => {
      const { rows } = await admin.query(
        "SELECT pid FROM pg_stat_activity WHERE application_name = $1 AND backend_type = 'client backend' AND state = 'idle'",
        [applicationName],
      );
      return rows.length === 1 ? rows[0].pid : null;
    });
    await admin.query('SELECT pg_terminate_backend($1)', [metadata]);
    await admin.query(`INSERT INTO "${schema}".items VALUES
      (2, '2020-01-01 00:00:00.123456', '2020-01-01 00:00:00.12345+00',
       '12:34:56.1234', B'10101', B'1', '-Infinity', 'NaN', '{{5,6},{7,8}}', point(-3, 4))`);
    await until(() => received.some((record) => operation(record) === 'c'));
    const streamed = received.find((record) => operation(record) === 'c').value.get('after');
    assert.equal(streamed.get('stamp'), 1577836800123456n);
    assert.equal(streamed.get('real_value'), -Infinity);
    assert.ok(Number.isNaN(streamed.get('double_value')));
    assert.deepEqual(streamed.get('matrix'), [[5, 6], [7, 8]]);
    assert.equal(streamed.get('location').get('x'), -3);
    controller.abort();
    await running;
    running = undefined;
  } finally {
    clearTimeout(timeout);
    controller.abort();
    await running?.catch(() => undefined);
    await admin.query('SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1', [slot]);
    await admin.query(`DROP PUBLICATION IF EXISTS "${publication}"`);
    await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
    await admin.end();
    await offsets.close();
    await checkpoints.close();
  }
});
