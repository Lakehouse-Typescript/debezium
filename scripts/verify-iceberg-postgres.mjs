// Run with pg_virtualenv -t -o wal_level=logical node scripts/verify-iceberg-postgres.mjs
import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { Client } from 'pg';
import { defineSchema, required } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { DebeziumServer, MemorySourceOffsetStore } from '../dist/index.js';

const { PGHOST, PGPORT, PGDATABASE, PGUSER, PGPASSWORD } = process.env;
assert.ok(PGHOST && PGPORT && PGDATABASE && PGUSER, 'Run inside pg_virtualenv with wal_level=logical');
const id = randomBytes(6).toString('hex');
const schema = 'shop_' + id;
const slot = 'slot_' + id;
const publication = 'pub_' + id;
const root = await mkdtemp(join(tmpdir(), 'dbz-iceberg-postgres-'));
const location = join(root, 'orders');
const offsets = new MemorySourceOffsetStore();
const client = new Client();
let server;
try {
  await client.connect();
  await client.query('CREATE SCHEMA ' + schema);
  await client.query('CREATE TABLE ' + schema + '.orders (id bigint PRIMARY KEY, name text NOT NULL, note text NOT NULL)');
  await client.query('ALTER TABLE ' + schema + '.orders ALTER note SET STORAGE EXTERNAL');
  await client.query("INSERT INTO " + schema + ".orders VALUES (1, 'initial', repeat('a', 9000)), (2, 'old', 'removed')");
  await LocalTable.create(location, defineSchema([required('id', 'long'), required('name', 'string'), required('note', 'string')]));
  const config = {
    'database.hostname': PGHOST, 'database.port': PGPORT, 'database.dbname': PGDATABASE, 'database.user': PGUSER,
    ...(PGPASSWORD && { 'database.password': PGPASSWORD }),
    'plugin.name': 'pgoutput', 'topic.prefix': 'app', 'slot.name': slot, 'publication.name': publication,
    'publication.autocreate.mode': 'filtered', 'slot.drop.on.stop': 'true',
    'table.include.list': schema + '\\.orders', 'status.update.interval.ms': '100',
    'debezium.sink.type': 'iceberg', 'debezium.sink.iceberg.location': location,
    'debezium.sink.iceberg.topic': 'app.' + schema + '.orders', 'debezium.sink.iceberg.keys': 'id',
  };
  server = DebeziumServer.builder({ connectorName: 'postgres', config, offsets }).build();
  let failure;
  void server.run().catch(error => { failure = error; });
  async function waitFor(expected) {
    const deadline = Date.now() + 20000;
    let rows;
    do {
      if (failure) throw failure;
      const table = await LocalTable.open(location);
      rows = (await Array.fromAsync(table.scan())).sort((a, b) => Number(a.id - b.id));
      if (rows.length === expected.length && rows.every((row, index) =>
        row.id === expected[index].id && row.name === expected[index].name && row.note === expected[index].note)) return;
      await delay(40);
    } while (Date.now() < deadline);
    assert.deepEqual(rows, expected);
  }
  await waitFor([{ id: 1n, name: 'initial', note: 'a'.repeat(9000) }, { id: 2n, name: 'old', note: 'removed' }]);
  await client.query("BEGIN; UPDATE " + schema + ".orders SET name = 'updated' WHERE id = 1; " +
    "DELETE FROM " + schema + ".orders WHERE id = 2; " +
    "INSERT INTO " + schema + ".orders VALUES (9007199254740993, 'new', '__debezium_unavailable_value'); COMMIT");
  await waitFor([{ id: 1n, name: 'updated', note: 'a'.repeat(9000) },
    { id: 9007199254740993n, name: 'new', note: '__debezium_unavailable_value' }]);
  await client.query("BEGIN; UPDATE " + schema + ".orders SET note=repeat('x',9000) WHERE id=1; " +
    "UPDATE " + schema + ".orders SET name='changed' WHERE id=1; COMMIT");
  await waitFor([{ id: 1n, name: 'changed', note: 'x'.repeat(9000) },
    { id: 9007199254740993n, name: 'new', note: '__debezium_unavailable_value' }]);
  console.log('PostgreSQL snapshot, updates, delete, TOAST and bigint insert reached Iceberg.');
} finally {
  try {
    await server?.stop();
  } finally {
    await offsets.close();
    try {
      await client.query('SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1', [slot]);
      await client.query('DROP PUBLICATION IF EXISTS ' + publication);
      await client.query('DROP SCHEMA IF EXISTS ' + schema + ' CASCADE');
    } finally {
      await client.end();
      await rm(root, { recursive: true, force: true });
    }
  }
}
