import { randomBytes } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import pg from 'pg';
import { MemoryOffsetStore, PostgresConnector } from '../dist/index.js';
import { lsnToBigInt } from '../dist/postgres/protocol.js';

// Run after building, against a PostgreSQL instance with logical replication.
// Connection settings use PGHOST, PGPORT, PGUSER, PGDATABASE, and PGPASSWORD.
function positiveInteger(name, fallback) {
  const value = Number(process.env[name] ?? fallback);
  if (!Number.isSafeInteger(value) || value < 1) throw new Error(`${name} must be a positive integer`);
  return value;
}

const events = positiveInteger('DEBEZIUM_BENCH_EVENTS', 600);
const ackMs = positiveInteger('DEBEZIUM_BENCH_ACK_MS', 5);
const connection = {
  host: process.env.PGHOST ?? '127.0.0.1',
  port: Number(process.env.PGPORT ?? 5432),
  user: process.env.PGUSER ?? 'postgres',
  database: process.env.PGDATABASE ?? 'postgres',
  ...(process.env.PGPASSWORD === undefined ? {} : { password: process.env.PGPASSWORD }),
};

async function waitFor(check, failure = () => undefined) {
  const deadline = Date.now() + 60_000;
  while (!(await check())) {
    if (failure()) throw failure();
    if (Date.now() >= deadline) throw new Error('PostgreSQL benchmark timed out');
    await delay(5);
  }
}

async function run(admin, batchSize) {
  const suffix = randomBytes(6).toString('hex');
  const schema = `bench_${suffix}`, slotName = `slot_${suffix}`, publicationName = `pub_${suffix}`;
  const store = new MemoryOffsetStore();
  const controller = new AbortController();
  let ready = false, failure, running, connector;
  let delivered = 0, deliveries = 0, saves = 0, savedLsn, deliveredLsn;
  const seen = new Set();
  const save = store.save.bind(store);
  store.save = async (checkpoint) => {
    await save(checkpoint);
    saves += 1;
    savedLsn = lsnToBigInt(checkpoint.lsn);
  };
  await admin.query(`CREATE SCHEMA ${schema}`);
  try {
    await admin.query(`CREATE TABLE ${schema}.items (id integer PRIMARY KEY, value text)`);
    connector = new PostgresConnector({
      connection, slotName, publicationName, topicPrefix: 'bench',
      pluginName: 'pgoutput', publicationAutoCreateMode: 'filtered', snapshotMode: 'no-data',
      tableIncludeList: [`${schema}\\.items`], streamingBatchSize: batchSize,
      streamingBatchIntervalMs: 25,
    }, store, {
      async writeBatch(records, metadata) {
        const changes = records.filter((record) => record.value?.op === 'c');
        if (!changes.length) return;
        deliveries += 1;
        await delay(ackMs);
        for (const record of changes) {
          if (seen.has(record.key.id)) throw new Error('Duplicate benchmark row');
          seen.add(record.key.id);
          delivered += 1;
        }
        deliveredLsn = metadata.sourceOffset.lsn;
      },
      async close() {},
    });
    running = connector.run({
      signal: controller.signal,
      logger: ({ message }) => { if (message.includes('replication streaming')) ready = true; },
    });
    void running.catch((error) => { failure = error; });
    await waitFor(() => ready, () => failure);
    saves = 0;
    const start = performance.now();
    await admin.query(`DO $body$ BEGIN FOR i IN 1..${events} LOOP ` +
      `INSERT INTO ${schema}.items VALUES (i, i::text); COMMIT; END LOOP; END $body$`);
    await waitFor(() => delivered === events && savedLsn === deliveredLsn, () => failure);
    const elapsedMs = performance.now() - start;
    return { batchSize, events: delivered, ackMs, deliveries, saves,
      elapsedMs: Math.round(elapsedMs), eventsPerSecond: Math.round(delivered * 1000 / elapsedMs) };
  } finally {
    controller.abort();
    await running?.catch(() => undefined);
    await connector?.close();
    await waitFor(async () => {
      const result = await admin.query('SELECT active FROM pg_replication_slots WHERE slot_name = $1', [slotName]);
      return result.rows[0]?.active !== true;
    });
    await admin.query('SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1', [slotName]);
    await admin.query(`DROP PUBLICATION IF EXISTS ${publicationName}`);
    await admin.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
  }
}

const admin = new pg.Client(connection);
await admin.connect();
try {
  for (const batchSize of [1, 128, 128, 1]) {
    console.log(JSON.stringify(await run(admin, batchSize)));
  }
} finally {
  await admin.end();
}
