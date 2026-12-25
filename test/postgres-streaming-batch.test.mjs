import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import pg from 'pg';
import {
  createBuiltInConnectorRegistry, MemoryOffsetStore, MemorySourceOffsetStore, PostgresConnector, SourceWorker,
} from '../dist/index.js';
import { normalizePostgresOptions } from '../dist/postgres/config.js';
import { lsnToBigInt } from '../dist/postgres/protocol.js';

const host = process.env.DEBEZIUM_TEST_POSTGRES_HOST;
const connection = {
  host,
  port: Number(process.env.DEBEZIUM_TEST_POSTGRES_PORT ?? 5432),
  database: process.env.DEBEZIUM_TEST_POSTGRES_DATABASE ?? 'postgres',
  user: process.env.DEBEZIUM_TEST_POSTGRES_USER ?? 'postgres',
  ...(process.env.DEBEZIUM_TEST_POSTGRES_PASSWORD === undefined
    ? {} : { password: process.env.DEBEZIUM_TEST_POSTGRES_PASSWORD }),
};

async function waitFor(check, failure = () => undefined) {
  const deadline = Date.now() + 60_000;
  while (Date.now() < deadline) {
    const error = failure();
    if (error) throw error;
    if (await check()) return;
    await delay(25);
  }
  throw new Error('Timed out waiting for PostgreSQL streaming');
}

async function withDatabase(run) {
  const suffix = randomBytes(6).toString('hex');
  const schema = 'batch_' + suffix;
  const slotName = 'batch_slot_' + suffix;
  const publicationName = 'batch_pub_' + suffix;
  const admin = new pg.Client({ ...connection, connectionTimeoutMillis: 5000 });
  const options = {
    connection, slotName, publicationName, topicPrefix: 'batch',
    pluginName: 'pgoutput', publicationAutoCreateMode: 'filtered', snapshotMode: 'no-data',
    tableIncludeList: [schema + '\\.items'],
    streamingBatchSize: 10, streamingBatchIntervalMs: 2000, streamingBatchMaxBytes: 1024 * 1024,
  };
  await admin.connect();
  try {
    await admin.query('CREATE SCHEMA ' + schema);
    await admin.query('CREATE TABLE ' + schema + '.items (id integer PRIMARY KEY, value text)');
    const insert = async (first, last) => {
      await admin.query('DO $body$ BEGIN FOR i IN ' + first + '..' + last +
        ' LOOP INSERT INTO ' + schema + '.items VALUES (i, i::text); COMMIT; END LOOP; END $body$');
    };
    await run({ admin, options, insert });
  } finally {
    try {
      await waitFor(async () => {
        const result = await admin.query('SELECT active FROM pg_replication_slots WHERE slot_name = $1', [slotName]);
        return result.rows[0]?.active !== true;
      });
      await admin.query('SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1', [slotName]);
      await admin.query('DROP PUBLICATION IF EXISTS ' + publicationName);
      await admin.query('DROP SCHEMA IF EXISTS ' + schema + ' CASCADE');
    } finally {
      await admin.end();
    }
  }
}

function start(options, offsets, writeBatch) {
  const controller = new AbortController();
  const connector = new PostgresConnector(options, offsets, { writeBatch, async close() {} });
  let ready = false;
  let failure;
  const running = connector.run({
    signal: controller.signal,
    logger: ({ message }) => { if (message.includes('replication streaming')) ready = true; },
  });
  void running.catch(error => { failure = error; });
  return {
    running,
    ready: () => ready,
    failure: () => failure,
    async stop() {
      controller.abort();
      await running.catch(() => undefined);
      await connector.close();
    },
  };
}

test('validates PostgreSQL streaming batch limits', () => {
  const options = {
    connection: { database: 'app' }, slotName: 'slot', publicationName: 'publication', topicPrefix: 'app',
  };
  const defaults = normalizePostgresOptions(options);
  assert.equal(defaults.streamingBatchSize, 128);
  assert.equal(normalizePostgresOptions({ ...options, streamingBatchSize: 1 }).streamingBatchSize, 1);
  assert.equal(defaults.streamingBatchIntervalMs, 25);
  assert.equal(defaults.streamingBatchMaxBytes, 16 * 1024 * 1024);
  for (const invalid of [
    { streamingBatchSize: 0 }, { streamingBatchSize: 10001 }, { streamingBatchIntervalMs: 0 },
    { streamingBatchMaxBytes: 0 }, { streamingBatchMaxBytes: 1.5 },
  ]) assert.throws(() => normalizePostgresOptions({ ...options, ...invalid }));
});

test('a trailing empty transaction advances the checkpoint without changing the last record offset', async () => {
  const events = [];
  const connector = new PostgresConnector({
    connection: { database: 'app' }, slotName: 'slot', publicationName: 'publication', topicPrefix: 'app',
  }, {
    async save(checkpoint) { events.push(['save', checkpoint.lsn]); },
  }, {
    async writeBatch(records, metadata) {
      assert.equal(records.length, 1);
      assert.equal(metadata.sourceOffset, metadata.sourceOffsets.at(-1));
      events.push(['write', metadata.sourceOffset.lsn]);
    },
  });
  connector.checkpoint = { lsn: '0/1' };
  await connector.persistStreamingBatches([
    { batch: { lsn: '0/2', records: [{ key: { id: 1 } }] }, sourceOffset: { lsn: 2n } },
    { batch: { lsn: '0/3', records: [] }, sourceOffset: { lsn: 3n } },
  ], { async acknowledge(lsn) { events.push(['ack', lsn]); } });
  assert.deepEqual(events, [['write', 2n], ['save', '0/3'], ['ack', '0/3']]);
});

test('groups committed transactions and flushes idle records with their own offsets', { skip: !host }, async () => {
  await withDatabase(async ({ options, insert }) => {
    const offsets = new MemoryOffsetStore();
    const groups = [];
    const session = start(options, offsets, async (records, metadata) => {
      const changes = records.filter(record => record.value?.op === 'c');
      if (changes.length === 0) return;
      assert.equal(metadata.sourceOffsets.length, changes.length);
      assert.equal(metadata.sourceOffset, metadata.sourceOffsets.at(-1));
      for (let index = 0; index < changes.length; index++) {
        assert.equal(metadata.sourceOffsets[index].txId, BigInt(changes[index].value.source.txId));
      }
      groups.push({ changes, offsets: metadata.sourceOffsets });
    });
    try {
      await waitFor(session.ready, session.failure);
      await insert(1, 40);
      await waitFor(() => groups.flatMap(group => group.changes).length === 40, session.failure);
      assert.ok(groups.some(group => group.changes.length > 1));
      await insert(41, 41);
      await waitFor(() => groups.flatMap(group => group.changes).length === 41, session.failure);
      const lastOffset = groups.at(-1).offsets.at(-1).lsn;
      await waitFor(async () => lsnToBigInt((await offsets.load()).lsn) >= lastOffset, session.failure);
      const ids = groups.flatMap(group => group.changes.map(record => record.key.id));
      assert.deepEqual(ids, Array.from({ length: 41 }, (_, index) => index + 1));
    } finally {
      await session.stop();
    }
  });
});

test('a failed grouped delivery resumes from the previous durable checkpoint', { skip: !host }, async () => {
  await withDatabase(async ({ options, insert }) => {
    const offsets = new MemoryOffsetStore();
    const failed = start(options, offsets, async records => {
      if (records.some(record => record.value?.op === 'c')) throw new Error('delivery failed');
    });
    let initial;
    try {
      await waitFor(failed.ready, failed.failure);
      initial = await offsets.load();
      await insert(1, 10);
      await waitFor(() => failed.failure() !== undefined);
      await assert.rejects(failed.running);
      assert.equal((await offsets.load()).lsn, initial.lsn);
    } finally {
      await failed.stop();
    }
    const received = [];
    const resumed = start(options, offsets, async records => {
      for (const record of records) if (record.value?.op === 'c') received.push(record.key.id);
    });
    try {
      await waitFor(() => received.length === 10, resumed.failure);
      assert.deepEqual(received, Array.from({ length: 10 }, (_, index) => index + 1));
    } finally {
      await resumed.stop();
    }
  });
});

test('periodic status updates confirm only durable WAL while delivery is blocked', { skip: !host }, async () => {
  await withDatabase(async ({ admin, options, insert }) => {
    const offsets = new MemoryOffsetStore();
    let entered = false;
    let release;
    const gate = new Promise(resolve => { release = resolve; });
    const session = start({
      ...options, lsnFlushMode: 'connector_and_driver',
      statusUpdateIntervalMs: 100, streamingBatchIntervalMs: 50,
    }, offsets, async records => {
      if (!records.some(record => record.value?.op === 'c')) return;
      entered = true;
      await gate;
    });
    try {
      await waitFor(session.ready, session.failure);
      const initial = await offsets.load();
      await insert(1, 1);
      await waitFor(() => entered, session.failure);
      await delay(1500);
      const result = await admin.query(
        'SELECT confirmed_flush_lsn <= $2::pg_lsn AS safe FROM pg_replication_slots WHERE slot_name = $1',
        [options.slotName, initial.lsn],
      );
      assert.equal(result.rows[0].safe, true);
      release();
      await waitFor(async () => (await offsets.load()).lsn !== initial.lsn, session.failure);
    } finally {
      release();
      await session.stop();
    }
  });
});

test('Connect preserves individual offsets inside a grouped delivery', { skip: !host }, async () => {
  await withDatabase(async ({ admin, options, insert }) => {
    const config = {
      'database.hostname': connection.host, 'database.port': String(connection.port),
      'database.dbname': connection.database, 'database.user': connection.user,
      ...(connection.password === undefined ? {} : { 'database.password': connection.password }),
      'plugin.name': 'pgoutput', 'topic.prefix': options.topicPrefix, 'slot.name': options.slotName,
      'publication.name': options.publicationName, 'publication.autocreate.mode': 'filtered',
      'snapshot.mode': 'no_data', 'table.include.list': options.tableIncludeList[0],
      'postgres.streaming.batch.size': '10', 'postgres.streaming.batch.interval.ms': '2000',
      'postgres.streaming.batch.max.bytes': '1048576', 'max.batch.size': '100',
    };
    const controller = new AbortController();
    const groups = [];
    const { connector } = createBuiltInConnectorRegistry().create('postgres', config);
    const worker = new SourceWorker({
      connector, config, offsets: new MemorySourceOffsetStore(),
      writer: {
        async writeBatch(records) {
          const changes = records.filter(record => record.valueSchema?.field('op') !== undefined && record.value?.get('op') === 'c');
          if (changes.length > 0) groups.push(changes);
        },
      },
    });
    let failure;
    const running = worker.run({ signal: controller.signal });
    void running.catch(error => { failure = error; });
    try {
      await waitFor(async () => {
        // A slot is active before it has a position; the connector does not receive what is committed until then.
        const result = await admin.query('SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name = $1', [options.slotName]);
        return result.rows[0] !== undefined && result.rows[0].confirmed_flush_lsn !== null;
      }, () => failure);
      await insert(1, 20);
      await waitFor(() => groups.flat().length === 20, () => failure);
      assert.ok(groups.some(group => group.length > 1));
      const offsets = groups.flat().map(record => record.sourceOffset.lsn);
      assert.equal(new Set(offsets).size, 20);
      assert.ok(offsets.every((offset, index) => index === 0 || offset > offsets[index - 1]));
    } finally {
      controller.abort();
      await running.catch(() => undefined);
    }
  });
});
