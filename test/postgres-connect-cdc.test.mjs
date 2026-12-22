import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import pg from 'pg';
import { createBuiltInConnectorRegistry, MemorySourceOffsetStore, SourceWorker } from '../dist/index.js';

const host = process.env.DEBEZIUM_TEST_POSTGRES_HOST;
const port = Number(process.env.DEBEZIUM_TEST_POSTGRES_PORT ?? 5432);
const database = process.env.DEBEZIUM_TEST_POSTGRES_DATABASE ?? 'postgres';
const user = process.env.DEBEZIUM_TEST_POSTGRES_USER ?? 'postgres';
const password = process.env.DEBEZIUM_TEST_POSTGRES_PASSWORD;

test('Connect configuration captures only included PostgreSQL tables', { skip: !host }, async () => {
  const suffix = randomBytes(6).toString('hex');
  const schema = 'connect_' + suffix, slot = 'slot_' + suffix, publication = 'pub_' + suffix;
  const admin = new pg.Client({ host, port, database, user, ...(password === undefined ? {} : { password }) });
  const config = {
    'connector.class': 'io.debezium.connector.postgresql.PostgresConnector',
    'database.hostname': host, 'database.port': String(port), 'database.dbname': database, 'database.user': user,
    ...(password === undefined ? {} : { 'database.password': password }),
    'plugin.name': 'pgoutput', 'topic.prefix': 'connect_test', 'slot.name': slot, 'publication.name': publication,
    'publication.autocreate.mode': 'filtered', 'slot.drop.on.stop': 'true',
    'table.include.list': schema + '\\.items', 'table.exclude.list': '',
    'status.update.interval.ms': '100',
  };
  const controller = new AbortController(), records = [];
  let running;
  await admin.connect();
  try {
    await admin.query(`CREATE SCHEMA "${schema}"`);
    await admin.query(`CREATE TABLE "${schema}".items (id integer PRIMARY KEY, name text)`);
    await admin.query(`CREATE TABLE "${schema}".ignored (id integer PRIMARY KEY)`);
    await admin.query(`INSERT INTO "${schema}".items VALUES (1, 'first')`);
    await admin.query(`INSERT INTO "${schema}".ignored VALUES (1)`);
    const { connector } = createBuiltInConnectorRegistry().create('postgres', config);
    const worker = new SourceWorker({
      connector, config, offsets: new MemorySourceOffsetStore(),
      writer: { async writeBatch(batch) { records.push(...batch); } },
    });
    running = worker.run({ signal: controller.signal });
    void running.catch((error) => controller.abort(error));
    async function until(op) {
      const deadline = Date.now() + 20000;
      while (Date.now() < deadline) {
        if (controller.signal.aborted) throw controller.signal.reason;
        if (records.some(r => r.valueSchema?.field('op') !== undefined && r.value?.get('op') === op)) return;
        await delay(25);
      }
      throw new Error('Timed out waiting for operation ' + op);
    }
    await until('r');
    await admin.query(`UPDATE "${schema}".items SET name = 'updated' WHERE id = 1`);
    await admin.query(`INSERT INTO "${schema}".ignored VALUES (2)`);
    await until('u');
    assert.ok(records.every(r => !r.topic.includes('ignored')));
    assert.ok(records.some(r => r.topic.endsWith('.items')));
  } finally {
    controller.abort();
    await running?.catch(() => undefined);
    await admin.query('SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1', [slot]);
    await admin.query(`DROP PUBLICATION IF EXISTS "${publication}"`);
    await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
    await admin.end();
  }
});
