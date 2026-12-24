import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import pg from 'pg';
import { createBuiltInConnectorRegistry, SourceWorker } from '../dist/index.js';
import { StoredOffsetStore } from '../scripts/fixtures/stored-offsets.mjs';

const host = process.env.DEBEZIUM_TEST_POSTGRES_HOST;
const port = Number(process.env.DEBEZIUM_TEST_POSTGRES_PORT ?? 5432);
const database = process.env.DEBEZIUM_TEST_POSTGRES_DATABASE ?? 'postgres';
const user = process.env.DEBEZIUM_TEST_POSTGRES_USER ?? 'postgres';
const password = process.env.DEBEZIUM_TEST_POSTGRES_PASSWORD;
const credentials = password === undefined ? {} : { password };

/** Creates a schema, runs the connector on it, and removes everything it made. */
async function withConnector(setup, use, overrides = {}) {
  const suffix = randomBytes(6).toString('hex');
  const schema = `parity_${suffix}`, slot = `slot_${suffix}`, publication = `pub_${suffix}`;
  const admin = new pg.Client({ host, port, database, user, ...credentials });
  const running = new Set();
  const offsets = new StoredOffsetStore();
  const config = {
    'connector.class': 'io.debezium.connector.postgresql.PostgresConnector',
    'database.hostname': host, 'database.port': String(port), 'database.dbname': database, 'database.user': user,
    ...(password === undefined ? {} : { 'database.password': password }),
    'plugin.name': 'pgoutput', 'topic.prefix': 'parity', 'slot.name': slot, 'publication.name': publication,
    'publication.autocreate.mode': 'filtered', 'schema.include.list': schema, 'include.schema.changes': 'false',
    'slot.retry.delay.ms': '200', 'status.update.interval.ms': '100', ...overrides,
  };
  function start(write = async () => undefined, changes = {}) {
    const controller = new AbortController(), records = [];
    const { connector } = createBuiltInConnectorRegistry().create('postgres', { ...config, ...changes });
    const worker = new SourceWorker({ connector, config: { ...config, ...changes }, offsets,
      writer: { async writeBatch(batch) { await write(batch); records.push(...batch); } } });
    const run = { records, failure: null, stop: async () => { controller.abort(); await run.done; running.delete(run); },
      until: async (condition, what) => {
        for (const deadline = Date.now() + 40_000; Date.now() < deadline; await delay(20)) {
          if (await condition(records)) return;
          if (run.failure !== null) throw run.failure;
        }
        throw new Error(`Timed out waiting for ${what}`);
      } };
    run.done = worker.run({ signal: controller.signal }).catch((error) => { run.failure = error; });
    running.add(run);
    return run;
  }
  await admin.connect();
  try {
    await admin.query(`CREATE SCHEMA "${schema}"`);
    await admin.query(`SET search_path TO "${schema}", public`);
    await admin.query(setup);
    await use({ admin, start, schema, slot, offsets });
  } finally {
    for (const run of [...running]) await run.stop();
    for (let attempt = 0; attempt < 50; attempt++) {
      const active = await admin.query('SELECT 1 FROM pg_replication_slots WHERE slot_name = $1 AND active', [slot]);
      if (active.rowCount === 0) break;
      await delay(100);
    }
    await admin.query('SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1', [slot]);
    await admin.query(`DROP PUBLICATION IF EXISTS "${publication}"`);
    await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
    await admin.end();
  }
}

const changes = (records, op) => records.filter((record) => record.value?.get('op') === op);

test('PostgreSQL keeps unchanged TOAST columns apart from data and streams domains and defaults', { skip: !host }, async () => {
  await withConnector(`
    CREATE TYPE mood AS ENUM ('sad', 'ok');
    CREATE DOMAIN amount AS numeric(10,2);
    CREATE TABLE items (id int PRIMARY KEY, touched int NOT NULL DEFAULT 3, price amount, feeling mood NOT NULL DEFAULT 'ok',
      body bytea, note text, seen timestamptz NOT NULL DEFAULT now());
    ALTER TABLE items ALTER body SET STORAGE EXTERNAL, ALTER note SET STORAGE EXTERNAL;
    INSERT INTO items VALUES (1, 1, 1.5, 'sad', repeat('b', 9000)::bytea, repeat('n', 9000));
  `, async ({ admin, start }) => {
    const run = start();
    await run.until((records) => changes(records, 'r').length === 1, 'the snapshot');
    await admin.query('UPDATE items SET touched = 2');
    await admin.query('ALTER TABLE items REPLICA IDENTITY FULL');
    await admin.query('UPDATE items SET touched = 4, price = 2.25');
    await run.until((records) => changes(records, 'u').length === 2, 'both updates');
    const [snapshot] = changes(run.records, 'r'), [first, second] = changes(run.records, 'u');
    assert.equal(Buffer.from(first.value.get('after').get('body')).toString(), '__debezium_unavailable_value');
    assert.equal(first.value.get('after').get('note'), '__debezium_unavailable_value');
    assert.equal(second.value.get('after').get('note'), 'n'.repeat(9000), 'the full old row still has the value');
    assert.deepEqual([...second.value.get('after').get('price')], [0, 225]);
    for (const record of [snapshot, first, second]) {
      const field = (name) => record.valueSchema.field('after').schema.field(name).schema;
      assert.equal(field('touched').optional, false);
      assert.equal(field('touched').defaultValue, 3);
      assert.equal(field('price').parameters.scale, '2');
      assert.equal(field('feeling').parameters.allowed, 'sad,ok');
      assert.equal(field('feeling').defaultValue, 'ok');
      assert.equal(field('seen').defaultValue, '1970-01-01T00:00:00.000000Z');
      assert.equal(record.valueSchema.field('source').schema.field('table').schema.optional, false);
    }
  });
});

test('PostgreSQL marks the position of every snapshot record', { skip: !host }, async () => {
  await withConnector(`
    CREATE TABLE a (id int PRIMARY KEY); CREATE TABLE b (id int PRIMARY KEY); CREATE TABLE c (id int PRIMARY KEY); CREATE TABLE d (id int);
    INSERT INTO a VALUES (1), (2), (3); INSERT INTO b VALUES (1); INSERT INTO c SELECT generate_series(1, 4);
  `, async ({ start }) => {
    const run = start();
    await run.until((records) => records.at(-1)?.value.get('source').get('snapshot') === 'last', 'the last row');
    assert.deepEqual(run.records.map((record) => record.value.get('source').get('snapshot')), [
      'first', 'true', 'last_in_data_collection', 'last_in_data_collection', 'first_in_data_collection', 'true', 'true', 'last',
    ]);
  }, { 'snapshot.fetch.size': '2' });
});

test('PostgreSQL waits for a replication slot that another connection still holds', { skip: !host }, async () => {
  await withConnector('CREATE TABLE items (id int PRIMARY KEY); INSERT INTO items VALUES (1);', async ({ admin, start }) => {
    const first = start();
    await first.until((records) => records.length === 1, 'the snapshot');
    await admin.query('INSERT INTO items VALUES (2)');
    await first.until((records) => changes(records, 'c').length === 1, 'the first insert');
    await delay(300);
    const second = start();
    await delay(1000);
    assert.equal(second.failure, null, 'a slot in use must be retried');
    await first.stop();
    await admin.query('INSERT INTO items VALUES (3)');
    await second.until((records) => changes(records, 'c').some((record) => record.key.get('id') === 3), 'the insert after the takeover');
  }, { 'slot.max.retries': '60' });
});

test('PostgreSQL starts again after it was killed before its first position was saved', { skip: !host }, async () => {
  await withConnector("CREATE TABLE items (id int PRIMARY KEY, data text); INSERT INTO items VALUES (1, 'old');", async ({ admin, start, schema }) => {
    const first = start(async () => { throw new Error('killed'); });
    await first.until(() => false, 'the crash').catch(() => undefined);
    assert.match(String(first.failure), /killed/);
    await admin.query("UPDATE items SET data = 'new' WHERE id = 1");
    await admin.query("INSERT INTO items VALUES (2, 'second')");
    const other = new pg.Client({ host, port, database, user, ...credentials });
    await other.connect();
    try {
      await other.query(`BEGIN; INSERT INTO "${schema}".items VALUES (3, 'open')`);
      const second = start();
      await delay(1500);
      await other.query('COMMIT');
      await second.until((records) => records.length >= 3, 'the snapshot');
      await admin.query("INSERT INTO items VALUES (4, 'streamed')");
      await second.until((records) => records.some((record) => record.key.get('id') === 4), 'the insert after the snapshot');
      assert.deepEqual(second.records.map((record) => [record.value.get('op'), ...['id', 'data'].map((name) => record.value.get('after').get(name))]),
        [['r', 1, 'new'], ['r', 2, 'second'], ['r', 3, 'open'], ['c', 4, 'streamed']]);
    } finally {
      await other.end();
    }
  }, { 'errors.max.retries': '0' });
});

for (const mode of ['initial', 'no_data']) {
  test(`PostgreSQL uses a slot that was created in advance with snapshot mode ${mode}`, { skip: !host }, async () => {
    await withConnector('CREATE TABLE items (id int PRIMARY KEY);', async ({ admin, start, slot, schema }) => {
      const publication = slot.replace('slot_', 'pub_');
      // PostgreSQL cannot decode changes that are older than the publication, so only the snapshot can read them.
      if (mode === 'no_data') await admin.query(`CREATE PUBLICATION "${publication}" FOR TABLE "${schema}".items`);
      await admin.query("SELECT pg_create_logical_replication_slot($1, 'pgoutput')", [slot]);
      await admin.query('INSERT INTO items VALUES (1)');
      const run = start();
      await run.until((records) => records.length >= 1, 'the first row');
      await admin.query('INSERT INTO items VALUES (2)');
      await run.until((records) => records.some((record) => record.key.get('id') === 2), 'the second row');
      assert.deepEqual(run.records.map((record) => [record.value.get('op'), record.key.get('id')]),
        [[mode === 'no_data' ? 'c' : 'r', 1], ['c', 2]]);
    }, { 'snapshot.mode': mode });
  });
}

test('PostgreSQL replays a transaction whose first parts were delivered before a crash', { skip: !host }, async () => {
  await withConnector('CREATE TABLE items (id int PRIMARY KEY, data text);', async ({ admin, start, slot }) => {
    let deliveries = 0;
    const first = start(async () => { if (++deliveries === 2) throw new Error('crash'); });
    await first.until(async () => (await admin.query(
      'SELECT 1 FROM pg_replication_slots WHERE slot_name = $1 AND confirmed_flush_lsn IS NOT NULL', [slot])).rowCount === 1, 'the slot');
    await admin.query("INSERT INTO items SELECT id, repeat('x', 4000) FROM generate_series(1, 10000) AS id");
    await first.until(() => first.failure !== null, 'the crash').catch(() => undefined);
    assert.ok(first.failure);
    const delivered = first.records.length;
    assert.ok(delivered > 0 && delivered < 10_000, `delivered ${delivered} records before the crash`);
    const second = start();
    await second.until((records) => records.length >= 10_000, 'the whole transaction');
    assert.deepEqual(second.records.map((record) => record.key.get('id')), Array.from({ length: 10_000 }, (_, index) => index + 1));
  }, { 'errors.max.retries': '0' });
});

test('PostgreSQL applies schema filters, configured keys, snapshot queries, and skipped operations', { skip: !host }, async () => {
  await withConnector(`
    CREATE TABLE items (id int PRIMARY KEY, sku text NOT NULL, name text); ALTER TABLE items REPLICA IDENTITY FULL;
    INSERT INTO items VALUES (1, 'a', 'one'), (2, 'b', 'two'), (3, 'c', 'three');
  `, async ({ admin, start, schema }) => {
    const run = start(undefined, {
      'message.key.columns': `${schema}\\.items:sku`, 'skipped.operations': 'd,t',
      'snapshot.select.statement.overrides': `${schema}.items`,
      [`snapshot.select.statement.overrides.${schema}.items`]: 'SELECT * FROM items WHERE id > 1;'.replace('items', `"${schema}".items`),
    });
    await run.until((records) => changes(records, 'r').length === 2, 'the snapshot');
    await admin.query("DELETE FROM items WHERE id = 1; UPDATE items SET name = 'zwei' WHERE id = 2; TRUNCATE items; INSERT INTO items VALUES (4, 'd', 'four')");
    await run.until((records) => changes(records, 'c').length === 1, 'the insert');
    assert.deepEqual(run.records.map((record) => [record.value.get('op'), record.key.get('sku'), record.keySchema.fields.length]),
      [['r', 'b', 1], ['r', 'c', 1], ['u', 'b', 1], ['c', 'd', 1]]);
    assert.ok(run.records.every((record) => record.topic === `parity.${schema}.items`));
  });
});

test('PostgreSQL emits truncates when no operation is skipped', { skip: !host }, async () => {
  await withConnector('CREATE TABLE items (id int PRIMARY KEY); INSERT INTO items VALUES (1);', async ({ admin, start }) => {
    const run = start();
    await run.until((records) => records.length === 1, 'the snapshot');
    await admin.query('TRUNCATE items');
    await run.until((records) => changes(records, 't').length === 1, 'the truncate');
  }, { 'skipped.operations': 'none' });
});

test('PostgreSQL heartbeats run their query and release WAL while captured tables are idle', { skip: !host }, async () => {
  await withConnector('CREATE TABLE items (id int PRIMARY KEY); CREATE TABLE other (id int); CREATE TABLE beats (id serial);',
    async ({ admin, start, schema, slot }) => {
      const run = start(undefined, {
        'table.include.list': `${schema}\\.items`, 'heartbeat.interval.ms': '100',
        'heartbeat.action.query': `INSERT INTO "${schema}".beats DEFAULT VALUES`,
      });
      const heartbeats = () => run.records.filter((record) => record.topic.startsWith('__debezium-heartbeat'));
      await run.until(() => heartbeats().length >= 2, 'heartbeats without any change');
      await admin.query('INSERT INTO other SELECT generate_series(1, 1000)');
      const { rows: [{ lsn }] } = await admin.query('SELECT pg_current_wal_lsn() AS lsn');
      for (const deadline = Date.now() + 20_000; ; await delay(50)) {
        const { rows: [{ confirmed }] } = await admin.query(
          'SELECT confirmed_flush_lsn >= $1::pg_lsn AS confirmed FROM pg_replication_slots WHERE slot_name = $2', [lsn, slot]);
        if (confirmed) break;
        assert.ok(Date.now() < deadline, 'the slot must move past changes to tables that are not captured');
      }
      assert.ok((await admin.query('SELECT count(*)::int AS count FROM beats')).rows[0].count >= 2);
      await run.stop();
      const next = start(undefined, { 'table.include.list': `${schema}\\.items` });
      await admin.query('INSERT INTO items VALUES (1)');
      await next.until((records) => changes(records, 'c').length === 1, 'the insert after a restart');
      assert.equal(run.failure, null);
    });
});

test('PostgreSQL resumes from Connect offsets after its options change', { skip: !host }, async () => {
  await withConnector('CREATE TABLE a (id int PRIMARY KEY); CREATE TABLE b (id int PRIMARY KEY); INSERT INTO a VALUES (1);',
    async ({ admin, start, schema }) => {
      const first = start(undefined, { 'table.include.list': `${schema}\\.a`, 'publication.autocreate.mode': 'all_tables' });
      await first.until((records) => records.length === 1, 'the snapshot');
      await admin.query('INSERT INTO a VALUES (2)');
      await first.until((records) => changes(records, 'c').length === 1, 'the first insert');
      await first.stop();
      await admin.query('INSERT INTO b VALUES (1)');
      const second = start(undefined, {
        'table.include.list': `${schema}\\.(a|b)`, 'publication.autocreate.mode': 'all_tables', 'tombstones.on.delete': 'false',
      });
      await second.until((records) => changes(records, 'c').length === 1, 'the insert into the added table');
      assert.equal(second.records[0].topic, `parity.${schema}.b`);
    });
});

test('PostgreSQL ignores signals that cannot be carried out and starts each table at its first row', { skip: !host }, async () => {
  const warnings = [];
  const listener = ({ code, message }) => { if (code?.startsWith('DEBEZIUM_S')) warnings.push(`${code} ${message}`); };
  process.on('warning', listener);
  try {
    await withConnector(`
      CREATE TABLE sig (id text PRIMARY KEY, type text, data text);
      CREATE TABLE a (id int PRIMARY KEY); CREATE TABLE b (id int PRIMARY KEY); CREATE TABLE keyless (id int);
      INSERT INTO a SELECT generate_series(1000, 1300); INSERT INTO b SELECT generate_series(1, 5);
    `, async ({ admin, start, schema }) => {
      const run = start(undefined, {
        'snapshot.mode': 'no_data', 'signal.data.collection': `${schema}.sig`, 'incremental.snapshot.chunk.size': '2',
      });
      const signal = (id, type, tables, conditions) => admin.query('INSERT INTO sig VALUES ($1, $2, $3)', [id, type, JSON.stringify({
        type: 'INCREMENTAL', 'data-collections': tables.map((table) => `${schema}.${table}`),
        ...(conditions === undefined ? {} : { 'additional-conditions': [{ 'data-collection': `${schema}.b`, filter: conditions }] }),
      })]);
      const reads = (table) => run.records.filter((record) => record.topic.endsWith(`.${table}`) &&
        record.value.get('source').get('snapshot') === 'incremental').map((record) => record.value.get('after').get('id'));
      await delay(500);
      await signal('unknown', 'execute-snapshot', ['missing']);
      await signal('pattern', 'execute-snapshot', ['(']);
      await signal('stop', 'stop-snapshot', ['(']);
      await signal('filter', 'execute-snapshot', ['b'], 'no_such_column = 1');
      await signal('keyless', 'execute-snapshot', ['keyless']);
      await signal('good', 'execute-snapshot', ['a', 'b']);
      await run.until(() => reads('a').length > 0, 'the first table');
      await signal('stop-a', 'stop-snapshot', ['a']);
      await run.until(() => reads('b').length === 5, 'the second table');
      assert.deepEqual(reads('b'), [1, 2, 3, 4, 5]);
      assert.ok(reads('a').length < 301, 'the first table must have been stopped');
      assert.equal(warnings.length, 5, warnings.join('\n'));
      assert.deepEqual(warnings.map((warning) => /'(\w+)' of type|incremental snapshot of .*\.(\w+):/.exec(warning).slice(1).find(Boolean)),
        ['unknown', 'pattern', 'stop', 'b', 'keyless']);
      // This filter only fails on the third row, when the first rows were already sent.
      await signal('partly', 'execute-snapshot', ['b'], '10 / (id - 3) <> 100');
      await run.done;
      assert.match(String(run.failure?.cause ?? run.failure), /division by zero/);
      assert.equal(reads('b').length, 7);
    });
  } finally {
    process.off('warning', listener);
  }
});

function snapshotWarnings(t) {
  const warnings = [];
  const listener = ({ code, message }) => { if (/^DEBEZIUM_S(?:IGNAL|NAPSHOT)_/.test(code)) warnings.push(message); };
  process.on('warning', listener);
  t.after(() => process.off('warning', listener));
  return warnings;
}

const snapshotTables = (rows = 6) => `CREATE TABLE signals (id text PRIMARY KEY, type text, data text);
  CREATE TABLE a (id int PRIMARY KEY); CREATE TABLE b (id int PRIMARY KEY);
  INSERT INTO a SELECT generate_series(1, ${rows}); INSERT INTO b SELECT generate_series(1, 5);`;
const snapshotConfig = (schema, extra = {}) => ({
  'snapshot.mode': 'no_data', 'signal.data.collection': `${schema}.signals`, 'incremental.snapshot.chunk.size': '2', ...extra,
});
const sendSignal = (client, schema, id, type, tables, filter) => client.query(`INSERT INTO "${schema}".signals VALUES ($1, $2, $3)`, [
  id, type, JSON.stringify({
    type: 'INCREMENTAL', 'data-collections': tables.map((table) => `${schema}.${table}`),
    ...(filter === undefined ? {} : { 'additional-conditions': [{ 'data-collection': `${schema}.a`, filter }] }),
  }),
]);
const rowsRead = (records, table) => records.filter((record) => record.topic.endsWith(`.${table}`) && record.value.get('op') === 'r')
  .map((record) => record.value.get('after').get('id'));

test('PostgreSQL incremental snapshots read a chunk again whose connection is lost at a watermark', { skip: !host }, async () => {
  await withConnector(snapshotTables(), async ({ admin, start, schema }) => {
    let release;
    const held = new Promise((resolve) => { release = resolve; });
    const run = start(async (batch) => { if (batch.some((record) => record.topic.endsWith('.b'))) await held; }, snapshotConfig(schema));
    await delay(700);
    // The connection ends while it writes the second close watermark, and again while it waits for the stream.
    await admin.query(`CREATE SEQUENCE closes;
      CREATE FUNCTION interrupt() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
        IF NEW.type = 'snapshot-window-close' AND nextval('"${schema}".closes') = 2 THEN PERFORM pg_terminate_backend(pg_backend_pid()); END IF;
        RETURN NEW; END $$;
      CREATE TRIGGER interrupt BEFORE INSERT ON signals FOR EACH ROW EXECUTE FUNCTION interrupt()`);
    await sendSignal(admin, schema, 'one', 'execute-snapshot', ['a']);
    await run.until((records) => rowsRead(records, 'a').includes(6), 'the last row');
    assert.deepEqual([...new Set(rowsRead(run.records, 'a'))], [1, 2, 3, 4, 5, 6]);
    await admin.query('INSERT INTO b VALUES (99)');
    await delay(200);
    await sendSignal(admin, schema, 'two', 'execute-snapshot', ['a']);
    await delay(200);
    release();
    await run.until((records) => rowsRead(records, 'a').filter((id) => id === 6).length >= 2, 'the second snapshot');
    assert.equal(run.failure, null);
  });
});

test('PostgreSQL incremental snapshots survive a connection that ends while a chunk waits for the stream', { skip: !host }, async () => {
  await withConnector(snapshotTables(), async ({ admin, start, schema }) => {
    let release;
    const held = new Promise((resolve) => { release = resolve; });
    const run = start(async (batch) => { if (batch.some((record) => record.topic.endsWith('.a'))) await held; }, snapshotConfig(schema));
    await delay(700);
    await sendSignal(admin, schema, 'one', 'execute-snapshot', ['a']);
    await delay(700);
    const ended = await admin.query(`SELECT pg_terminate_backend(pid) FROM pg_stat_activity
      WHERE query LIKE 'INSERT INTO "${schema}"."signals"%' AND pid <> pg_backend_pid()`);
    assert.equal(ended.rowCount, 1);
    await delay(200);
    release();
    await run.until((records) => new Set(rowsRead(records, 'a')).size === 6, 'all rows');
    assert.equal(run.failure, null);
  });
});

test('PostgreSQL skips a table whose first page fails and keeps a request that follows a stop', { skip: !host }, async (t) => {
  const warnings = snapshotWarnings(t);
  await withConnector(snapshotTables(400), async ({ admin, start, schema }) => {
    const run = start(undefined, snapshotConfig(schema));
    await delay(700);
    await admin.query(`INSERT INTO signals VALUES ('text', 'execute-snapshot', 'no JSON')`);
    // The largest key passes the condition, the first page does not.
    await sendSignal(admin, schema, 'bad', 'execute-snapshot', ['a', 'b'], '10 / (id - 1) <> 100');
    await run.until((records) => rowsRead(records, 'b').length === 5, 'the next table');
    assert.deepEqual(rowsRead(run.records, 'a'), []);
    assert.deepEqual(warnings.map((message) => message.split(' ')[0]), ['Ignored', 'Skipped']);
    await sendSignal(admin, schema, 'all', 'execute-snapshot', ['a']);
    await run.until((records) => rowsRead(records, 'a').length > 6, 'the first rows');
    await admin.query('BEGIN');
    await sendSignal(admin, schema, 'stop', 'stop-snapshot', ['a']);
    await sendSignal(admin, schema, 'again', 'execute-snapshot', ['a'], 'id > 395');
    await admin.query('COMMIT');
    await run.until((records) => rowsRead(records, 'a').includes(400), 'the request after the stop');
    assert.ok(rowsRead(run.records, 'a').length < 400);
    assert.equal(run.failure, null);
  });
});

test('PostgreSQL skips a table that is dropped after its first rows', { skip: !host }, async (t) => {
  const warnings = snapshotWarnings(t);
  await withConnector(snapshotTables(), async ({ admin, start, schema }) => {
    let release;
    const held = new Promise((resolve) => { release = resolve; });
    const run = start(async (batch) => { if (batch.some((record) => record.value.get('after').get('id') === 99)) await held; }, snapshotConfig(schema));
    await delay(700);
    await admin.query(`CREATE SEQUENCE opens;
      CREATE FUNCTION hold() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
        IF NEW.type = 'snapshot-window-open' AND nextval('"${schema}".opens') = 2 THEN INSERT INTO "${schema}".b VALUES (99); END IF;
        RETURN NEW; END $$;
      CREATE TRIGGER hold BEFORE INSERT ON signals FOR EACH ROW EXECUTE FUNCTION hold()`);
    await sendSignal(admin, schema, 'one', 'execute-snapshot', ['a', 'b']);
    await delay(700);
    await admin.query('DROP TABLE a');
    release();
    await run.until((records) => rowsRead(records, 'b').length === 6, 'the next table');
    assert.deepEqual(rowsRead(run.records, 'a'), [1, 2]);
    assert.equal(warnings.length, 1);
    assert.equal(run.failure, null);
  });
});

test('PostgreSQL read-only snapshots stop inside a window and between chunks, and go on after a restart', { skip: !host }, async () => {
  await withConnector(snapshotTables(3000), async ({ admin, start, schema }) => {
    const other = new pg.Client({ host, port, database, user, ...credentials });
    await other.connect();
    try {
      const config = snapshotConfig(schema, { 'read.only': 'true' });
      let run = start(undefined, config);
      await delay(700);
      // An older open transaction keeps the window of the first chunk open.
      await other.query(`BEGIN; INSERT INTO "${schema}".b VALUES (99)`);
      await sendSignal(admin, schema, 'one', 'execute-snapshot', ['a']);
      await delay(300);
      await sendSignal(admin, schema, 'stop one', 'stop-snapshot', ['a']);
      await delay(300);
      await other.query('COMMIT');
      await sendSignal(admin, schema, 'two', 'execute-snapshot', ['b']);
      for (let id = 1000; rowsRead(run.records, 'b').length < 6 && id < 1050; id++) {
        await admin.query('INSERT INTO b VALUES ($1)', [id * 10]);
        await delay(50);
      }
      assert.ok(rowsRead(run.records, 'b').length >= 6, 'the snapshot after a stopped one was not read');
      await delay(300);
      const before = rowsRead(run.records, 'a').length;
      await sendSignal(admin, schema, 'three', 'execute-snapshot', ['a']);
      await run.until((records) => rowsRead(records, 'a').length >= before + 12, 'the first chunks');
      await run.stop();
      const last = rowsRead(run.records, 'a').at(-1);
      run = start(undefined, config);
      await run.until((records) => rowsRead(records, 'a').length > 0, 'more rows after the restart');
      assert.ok(rowsRead(run.records, 'a')[0] >= last - 3, `continued at ${rowsRead(run.records, 'a')[0]} after ${last}`);
      await sendSignal(admin, schema, 'stop three', 'stop-snapshot', ['a']);
      await run.until((records) => records.some((record) => record.topic.endsWith('.signals') &&
        record.value.get('after').get('id') === 'stop three'), 'the stop signal');
      assert.ok(rowsRead(run.records, 'a').length < 2000);
      assert.equal(run.failure, null);
    } finally {
      await other.end();
    }
  });
});
