import assert from 'node:assert/strict';
import { randomBytes, randomInt } from 'node:crypto';
import { connect, createServer } from 'node:net';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import mysql from 'mysql2/promise';
import {
  createBuiltInConnectorRegistry, MemorySchemaHistoryStore, MySqlSourceConnector, Schema, SourceWorker,
} from '../dist/index.js';
import { StoredOffsetStore } from '../scripts/fixtures/stored-offsets.mjs';

const host = process.env.DEBEZIUM_TEST_MYSQL_HOST;
const connection = {
  host,
  port: Number(process.env.DEBEZIUM_TEST_MYSQL_PORT ?? 3306),
  user: process.env.DEBEZIUM_TEST_MYSQL_USER ?? 'root',
  password: process.env.DEBEZIUM_TEST_MYSQL_PASSWORD ?? '',
};

/** One database, one admin connection, and a connector that can be stopped and started again. */
async function withCapture(setup, options, body) {
  const database = `dbz_live_${randomBytes(6).toString('hex')}`;
  const admin = await mysql.createConnection({ ...connection, ssl: { rejectUnauthorized: false }, multipleStatements: true });
  const offsets = new StoredOffsetStore();
  const schemaHistoryStore = new MemorySchemaHistoryStore();
  const records = [];
  let controller;
  let running;
  const capture = {
    admin, database, offsets, records,
    writer: null,
    start(connector = new MySqlSourceConnector({
      connection, serverId: randomInt(60_000, 4_000_000), topicPrefix: 'live', databaseIncludeList: [database],
      includeSchemaChanges: false, schemaHistoryStore, reconnect: { initialDelayMs: 10, maxDelayMs: 50 },
      ...(typeof options === 'function' ? options(database) : options),
    }), config = {}) {
      controller = new AbortController();
      const { signal } = controller;
      const worker = new SourceWorker({
        connector, config, offsets,
        writer: { async writeBatch(batch) { await capture.writer?.(batch); records.push(...batch); } },
      });
      running = worker.run({ signal });
      const own = controller;
      void running.catch((error) => own.abort(error));
    },
    async stop() {
      if (running === undefined) return;
      controller.abort();
      const stopped = running;
      running = undefined;
      await stopped;
    },
    async until(check, message = 'capture') {
      const deadline = Date.now() + 30_000;
      while (!await check()) {
        if (controller.signal.aborted) throw controller.signal.reason;
        if (Date.now() > deadline) throw new Error(`Timed out waiting for ${message}; got ${records.length} records`);
        await delay(20);
      }
    },
    rows: (table) => records.filter((record) => record.topic === `live.${database}.${table}`),
  };
  try {
    await admin.query(`CREATE DATABASE \`${database}\` CHARACTER SET utf8mb4`);
    await admin.changeUser({ database });
    await admin.query(setup);
    await body(capture);
    await capture.stop();
  } finally {
    controller?.abort();
    await running?.catch(() => {});
    await admin.query(`DROP DATABASE IF EXISTS \`${database}\``);
    await admin.end();
  }
}

const op = (record) => record.value === null ? 'tombstone' : record.value.get('op');
const plain = (struct) => struct === null ? null : Object.fromEntries(struct.schema.fields.map(({ name }) => [name, struct.get(name)]));
const after = (record) => plain(record.value.get('after'));

test('MySQL snapshot rows and binlog rows have the same schema and values', { skip: !host }, async () => {
  const insert = (id) => `INSERT INTO kinds VALUES (${id}, 18446744073709551615, -99.99, 1.1, 1.1, b'100000001', 1, 2024, '2024-02-29',
    '2024-02-29 01:02:03.123456', '2024-02-29 01:02:03', '-12:34:56.000001', 'b,c', 'x,y', '{"a": [1, 2.5, null, "é"]}', x'0100', 'é☃', 'é',
    ST_GeomFromText('POINT(1 2)', 4326), DEFAULT)`;
  await withCapture(`SET sql_mode = ''; SET time_zone = '+00:00';
    CREATE TABLE kinds (id INT PRIMARY KEY, big BIGINT UNSIGNED, dec1 DECIMAL(10,2) NOT NULL DEFAULT 1.5, f FLOAT, d DOUBLE, bits BIT(9), flag BIT(1),
      y YEAR, day DATE, dt DATETIME(6), ts TIMESTAMP NULL, t TIME(6), e ENUM('a','b,c') NOT NULL, s SET('x','y'), j JSON, bin BINARY(4),
      text4 VARCHAR(20), latin VARCHAR(10) CHARACTER SET latin1, g GEOMETRY, doubled INT AS (id * 2) VIRTUAL);
    ${insert(1)}`, {}, async (capture) => {
    capture.start();
    await capture.until(() => capture.rows('kinds').length === 1, 'the snapshot');
    await capture.admin.query(insert(2));
    await capture.until(() => capture.rows('kinds').length === 2, 'the insert');
    const [snapshot, streamed] = capture.rows('kinds');
    assert.deepEqual([op(snapshot), op(streamed)], ['r', 'c']);
    assert.deepEqual(streamed.valueSchema, snapshot.valueSchema);
    const { g, ...expected } = after(snapshot);
    const { g: streamedGeometry, ...actual } = after(streamed);
    assert.deepEqual({ ...actual, id: 1, doubled: 2 }, expected);
    assert.deepEqual(plain(streamedGeometry), plain(g));
    assert.equal(g.get('srid'), 4326);
    assert.equal(expected.dt, 1709168523123456n);
    assert.equal(expected.ts, '2024-02-29T01:02:03Z');
    assert.equal(expected.t, -45296000001n);
    assert.equal(expected.e, 'b,c');
    assert.equal(expected.f, 1.1);
    assert.equal(expected.latin, 'é');
    assert.equal(expected.bits.length, 2);
    const row = snapshot.valueSchema.field('after').schema;
    assert.equal(row.field('dec1').schema.optional, false);
    assert.equal(row.field('ts').schema.name, 'io.debezium.time.ZonedTimestamp');
  });
});

test('MySQL rows written before a table change keep the columns they were written with', { skip: !host }, async () => {
  await withCapture(`CREATE TABLE t (id INT PRIMARY KEY, a VARCHAR(9), b VARCHAR(9)); CREATE TABLE gone (id INT PRIMARY KEY, v INT);
    CREATE TABLE swap (id INT PRIMARY KEY, a INT, b INT); INSERT INTO t VALUES (1, 'a1', 'b1')`, {}, async (capture) => {
    capture.start();
    await capture.until(() => capture.rows('t').length === 1, 'the snapshot');
    await capture.admin.query(`INSERT INTO t VALUES (2, 'a2', 'b2')`);
    await capture.until(async () => capture.rows('t').length === 2 &&
      (await capture.offsets.getOffset({ server: 'live' }))?.snapshot === undefined, 'the first insert');
    await capture.stop();
    await capture.admin.query(`INSERT INTO t VALUES (3, 'a3', 'b3'); ALTER TABLE t ADD COLUMN z VARCHAR(9) FIRST;
      INSERT INTO t VALUES ('z4', 4, 'a4', 'b4'); ALTER TABLE t DROP COLUMN a, CHANGE b bb VARCHAR(20) AFTER z; INSERT INTO t VALUES ('z5', 'b5', 5);
      INSERT INTO swap VALUES (1, 10, 20); ALTER TABLE swap CHANGE a x INT, CHANGE b a INT; ALTER TABLE swap CHANGE x b INT; INSERT INTO swap VALUES (2, 10, 20);
      INSERT INTO gone VALUES (1, 1); DROP TABLE gone; INSERT INTO t VALUES ('z6', 'b6', 6)`);
    capture.start();
    await capture.until(() => capture.rows('t').length === 6, 'the changes made while stopped');
    assert.deepEqual(capture.rows('t').slice(2).map(after), [
      { id: 3, a: 'a3', b: 'b3' }, { z: 'z4', id: 4, a: 'a4', b: 'b4' }, { z: 'z5', bb: 'b5', id: 5 }, { z: 'z6', bb: 'b6', id: 6 },
    ]);
    assert.deepEqual(capture.rows('swap').map(after), [{ id: 1, a: 10, b: 20 }, { id: 2, b: 10, a: 20 }]);
    assert.deepEqual(capture.rows('gone').map(after), [{ id: 1, v: 1 }]);
  });
});

test('a large MySQL transaction reaches a slow consumer completely, also after a lost connection', { skip: !host }, async () => {
  const count = 12_000;
  await withCapture('CREATE TABLE t (id INT PRIMARY KEY, v VARCHAR(100)); INSERT INTO t VALUES (0, NULL)', {
    maxQueueSize: 1_000, provideTransactionMetadata: true,
  }, async (capture) => {
    capture.start();
    await capture.until(() => capture.rows('t').length === 1, 'the snapshot');
    let largest = 0;
    capture.writer = async (batch) => {
      largest = Math.max(largest, batch.length);
      await delay(15);
    };
    await capture.admin.query(`SET cte_max_recursion_depth = 1000000`);
    await capture.admin.query(`INSERT INTO t WITH RECURSIVE n AS (SELECT 1 i UNION ALL SELECT i + 1 FROM n WHERE i < ${count}) SELECT i, REPEAT('v', 90) FROM n`);
    await capture.until(() => capture.rows('t').length > 2_000, 'the first part');
    const checkpoint = await capture.offsets.getOffset({ server: 'live' });
    const [processes] = await capture.admin.query('SHOW PROCESSLIST');
    for (const { Id, Command, User } of processes) {
      if (User === connection.user && Command.startsWith('Binlog Dump')) await capture.admin.query(`KILL ${Id}`).catch(() => {});
    }
    await capture.admin.query(`INSERT INTO t VALUES (-1, 'end')`);
    await capture.until(() => capture.rows('t').at(-1).key.get('id') === -1, 'the end of the transaction');
    const ids = capture.rows('t').slice(1, -1).map((record) => record.key.get('id'));
    assert.equal(new Set(ids).size, count);
    assert.equal(ids.at(-1), count);
    assert.ok(largest <= 2_048, `a batch held ${largest} records`);
    const end = capture.records.filter((record) => record.topic === 'live.transaction' && record.value.get('status') === 'END');
    assert.ok(end.some((record) => Number(record.value.get('event_count')) === count), `counts: ${end.map((record) => record.value.get('event_count'))}`);
    assert.ok((await capture.offsets.getOffset({ server: 'live' })).pos > (checkpoint?.pos ?? 0));
  });
});

test('MySQL statements inside and outside transactions produce the committed changes', { skip: !host }, async () => {
  await withCapture('CREATE TABLE t (id INT PRIMARY KEY, v VARCHAR(9)); CREATE TABLE nokey (v INT); INSERT INTO t VALUES (1, NULL)', {
    skippedOperations: [],
  }, async (capture) => {
    capture.start();
    await capture.until(() => capture.rows('t').length === 1, 'the snapshot');
    await capture.admin.query(`CREATE TABLE copied (PRIMARY KEY (id)) AS SELECT * FROM t;
      XA START 'a'; INSERT INTO t VALUES (2, 'xa'); XA END 'a'; XA PREPARE 'a'; XA COMMIT 'a';
      BEGIN; INSERT INTO t VALUES (3, 'gone'); ROLLBACK;
      BEGIN; INSERT INTO t VALUES (4, 'kept'); SAVEPOINT p; INSERT INTO t VALUES (5, 'gone'); ROLLBACK TO p; COMMIT;
      UPDATE t SET id = 6 WHERE id = 4; INSERT INTO nokey VALUES (1); DELETE FROM nokey; TRUNCATE TABLE t; INSERT INTO t VALUES (7, 'end')`);
    await capture.until(() => capture.rows('t').at(-1).key?.get('id') === 7, 'the last insert');
    assert.deepEqual(capture.rows('copied').map(after), [{ id: 1, v: null }]);
    assert.deepEqual(capture.rows('t').slice(1).map((record) => [op(record), record.key?.get('id')]), [
      ['c', 2], ['c', 4], ['d', 4], ['tombstone', 4], ['c', 6], ['t', undefined], ['c', 7],
    ]);
    assert.deepEqual(capture.rows('nokey').map(op), ['c', 'd', 'tombstone']);
    const [removed, , created] = capture.rows('t').slice(3);
    assert.deepEqual(removed.headers.map((header) => [header.key, header.value.get('id')]), [['__debezium.newkey', 6]]);
    assert.deepEqual(created.headers.map((header) => [header.key, header.value.get('id')]), [['__debezium.oldkey', 4]]);
  });
});

test('MySQL incremental snapshots read a table in chunks while changes arrive', { skip: !host }, async () => {
  await withCapture(`CREATE TABLE sig (id VARCHAR(64) PRIMARY KEY, type VARCHAR(32), data VARCHAR(2048));
    CREATE TABLE t (kind ENUM('b','a'), id INT, v VARCHAR(9), PRIMARY KEY (kind, id));
    INSERT INTO t VALUES ('b', 1, 'x'), ('a', 1, 'x'), ('a', 2, 'x'), ('b', 2, 'x'), ('b', 3, 'x')`, (database) => ({
    signalDataCollectionList: [`${database}.sig`], incrementalSnapshotChunkSize: 2, tableIncludeList: [`${database}[.]t`],
  }), async (capture) => {
    capture.start();
    await capture.until(() => capture.rows('t').length === 5, 'the snapshot');
    await capture.admin.query(`INSERT INTO t VALUES ('a', 3, 'x')`);
    await capture.until(() => capture.rows('t').length === 6, 'streaming');
    await capture.admin.query(`INSERT INTO sig VALUES ('s', 'execute-snapshot', ?)`, [
      JSON.stringify({ type: 'incremental', 'data-collections': [`${capture.database}.t`] }),
    ]);
    const incremental = () => capture.rows('t').filter((record) => record.value.get('source').get('snapshot') === 'incremental');
    await capture.until(() => incremental().length >= 6, 'the incremental snapshot');
    assert.deepEqual(incremental().map((record) => [record.key.get('kind'), record.key.get('id')]).sort(), [
      ['a', 1], ['a', 2], ['a', 3], ['b', 1], ['b', 2], ['b', 3],
    ]);
    await capture.admin.query(`UPDATE t SET v = 'y' WHERE kind = 'a' AND id = 3`);
    await capture.until(() => op(capture.rows('t').at(-1)) === 'u', 'streaming after the incremental snapshot');
  });
});

test('MySQL ignores signals that cannot be carried out and starts each table at its first row', { skip: !host }, async () => {
  const warnings = [];
  const listener = ({ code, message }) => { if (code?.startsWith('DEBEZIUM_S')) warnings.push(message); };
  process.on('warning', listener);
  try {
    await withCapture(`CREATE TABLE sig (id VARCHAR(64) PRIMARY KEY, type VARCHAR(32), data VARCHAR(2048));
      CREATE TABLE a (id INT PRIMARY KEY); CREATE TABLE b (id INT PRIMARY KEY); CREATE TABLE keyless (id INT);
      INSERT INTO a WITH RECURSIVE n (id) AS (SELECT 1000 UNION ALL SELECT id + 1 FROM n WHERE id < 1300) SELECT id FROM n;
      INSERT INTO b VALUES (1), (2), (3), (4), (5)`, (database) => ({
      signalDataCollectionList: [`${database}.sig`], incrementalSnapshotChunkSize: 2, snapshotMode: 'no_data',
    }), async (capture) => {
      const signal = (id, type, tables, filter) => capture.admin.query('INSERT INTO sig VALUES (?, ?, ?)', [id, type, JSON.stringify({
        type: 'INCREMENTAL', 'data-collections': tables.map((table) => `${capture.database}.${table}`),
        ...(filter === undefined ? {} : { 'additional-conditions': [{ 'data-collection': `${capture.database}.b`, filter }] }),
      })]);
      const reads = (table) => capture.rows(table).filter((record) => record.value.get('source').get('snapshot') === 'incremental')
        .map((record) => record.value.get('after').get('id'));
      capture.start();
      await delay(1_000);
      await signal('unknown', 'execute-snapshot', ['missing']);
      await signal('pattern', 'execute-snapshot', ['(']);
      await signal('filter', 'execute-snapshot', ['b'], 'no_such_column = 1');
      await signal('syntax', 'execute-snapshot', ['b'], 'id >');
      await signal('keyless', 'execute-snapshot', ['keyless']);
      await signal('good', 'execute-snapshot', ['a', 'b']);
      await capture.until(() => reads('a').length > 0, 'the first table');
      await signal('stop', 'stop-snapshot', ['a']);
      await capture.until(() => reads('b').length === 5, 'the second table');
      assert.deepEqual(reads('b'), [1, 2, 3, 4, 5]);
      assert.ok(reads('a').length < 301, 'the first table must have been stopped');
      assert.equal(warnings.length, 5, warnings.join('\n'));
    });
  } finally {
    process.off('warning', listener);
  }
});

test('MySQL Connect properties select columns, rows, formats, and heartbeats', { skip: !host }, async () => {
  await withCapture(`CREATE TABLE t (id INT PRIMARY KEY, secret VARCHAR(9), amount DECIMAL(6,2), big BIGINT UNSIGNED, bin VARBINARY(4), dt DATETIME);
    CREATE TABLE beat (id INT PRIMARY KEY, n INT); CREATE TABLE skipped (id INT PRIMARY KEY); INSERT INTO beat VALUES (1, 0); INSERT INTO skipped VALUES (1);
    INSERT INTO t VALUES (1, 's', 1.50, 7, x'01ff', '2024-02-29 01:02:03'), (2, 's', 2.50, 8, NULL, NULL)`, {}, async (capture) => {
    const { database } = capture;
    const config = {
      'connector.class': 'mysql', 'database.hostname': host, 'database.port': String(connection.port), 'database.user': connection.user,
      'database.password': connection.password, 'database.server.id': String(randomInt(60_000, 4_000_000)), 'topic.prefix': 'live',
      'database.include.list': database, 'table.include.list': `${database}.t,${database}.skipped`, 'column.exclude.list': `${database}.t.secret`,
      'snapshot.include.collection.list': `${database}.t`, 'snapshot.select.statement.overrides': `${database}.t`,
      [`snapshot.select.statement.overrides.${database}.t`]: `SELECT * FROM ${database}.t WHERE id > 1`,
      'decimal.handling.mode': 'string', 'bigint.unsigned.handling.mode': 'long', 'binary.handling.mode': 'hex', 'time.precision.mode': 'connect',
      'skipped.operations': 'u,t', 'heartbeat.interval.ms': '100', 'heartbeat.action.query': `UPDATE ${database}.beat SET n = n + 1`,
      'schema.history.internal': 'io.debezium.relational.history.MemorySchemaHistory', 'include.schema.changes': 'false', 'snapshot.locking.mode': 'none',
    };
    capture.start(createBuiltInConnectorRegistry().create('mysql', config).connector, config);
    await capture.until(() => capture.rows('t').length === 1, 'the snapshot');
    assert.deepEqual(after(capture.rows('t')[0]), { id: 2, amount: '2.50', big: 8n, bin: null, dt: null });
    await capture.admin.query(`INSERT INTO t VALUES (3, 's', 1.5, 9, x'01ff', '2024-02-29 01:02:03'); UPDATE t SET big = 1 WHERE id = 3; INSERT INTO skipped VALUES (2); DELETE FROM t WHERE id = 3`);
    await capture.until(() => capture.rows('t').length === 4, 'the changes');
    assert.deepEqual(capture.rows('t').map(op), ['r', 'c', 'd', 'tombstone']);
    assert.deepEqual(after(capture.rows('t')[1]), { id: 3, amount: '1.50', big: 9n, bin: '01ff', dt: 1709168523000n });
    assert.deepEqual(capture.rows('skipped').map(op), ['c']);
    await capture.until(() => capture.records.filter((record) => record.topic === '__debezium-heartbeat.live').length > 2, 'heartbeats');
    const [[beat]] = await capture.admin.query('SELECT n FROM beat');
    assert.ok(beat.n > 0);
  });
});

function snapshotWarnings(t) {
  const warnings = [];
  const listener = ({ code, message }) => { if (/^DEBEZIUM_S(?:IGNAL|NAPSHOT)_/.test(code)) warnings.push(message); };
  process.on('warning', listener);
  t.after(() => process.off('warning', listener));
  return warnings;
}

const snapshotTables = (rows = 6) => `CREATE TABLE signals (id VARCHAR(64) PRIMARY KEY, type VARCHAR(32), data VARCHAR(2048));
  CREATE TABLE a (id INT PRIMARY KEY, v VARCHAR(20)); CREATE TABLE b (id INT PRIMARY KEY);
  INSERT INTO a WITH RECURSIVE n (id) AS (SELECT 1 UNION ALL SELECT id + 1 FROM n WHERE id < ${rows}) SELECT id, 'x' FROM n;
  INSERT INTO b VALUES (1), (2), (3), (4), (5);`;
const snapshotOptions = (extra = {}) => (database) => ({
  signalDataCollectionList: [`${database}.signals`], incrementalSnapshotChunkSize: 2, snapshotMode: 'no_data', ...extra,
});
const sendSignal = ({ admin, database }, id, type, tables, filter) => admin.query('INSERT INTO signals VALUES (?, ?, ?)', [
  id, type, JSON.stringify({
    type: 'INCREMENTAL', 'data-collections': tables.map((table) => `${database}.${table}`),
    ...(filter === undefined ? {} : { 'additional-conditions': [{ 'data-collection': `${database}.a`, filter }] }),
  }),
]);
const rowsRead = (capture, table) => capture.rows(table).filter((record) => record.value.get('op') === 'r')
  .map((record) => record.value.get('after').get('id'));

test('MySQL skips a table whose first page fails and keeps a request that follows a stop', { skip: !host }, async (t) => {
  const warnings = snapshotWarnings(t);
  await withCapture(snapshotTables(400), snapshotOptions(), async (capture) => {
    capture.start();
    await delay(800);
    await capture.admin.query("INSERT INTO signals VALUES ('text', 'execute-snapshot', 'no JSON')");
    // The largest key passes the condition, the first page does not.
    await sendSignal(capture, 'bad', 'execute-snapshot', ['a', 'b'], "JSON_EXTRACT(IF(id = 1, '{', '{}'), '$') IS NOT NULL");
    await capture.until(() => rowsRead(capture, 'b').length === 5, 'the next table');
    assert.deepEqual(rowsRead(capture, 'a'), []);
    assert.deepEqual(warnings.map((message) => message.split(' ')[0]), ['Ignored', 'Skipped']);
    await sendSignal(capture, 'all', 'execute-snapshot', ['a']);
    await capture.until(() => rowsRead(capture, 'a').length > 6, 'the first rows');
    await capture.admin.query('BEGIN');
    await sendSignal(capture, 'stop', 'stop-snapshot', ['a']);
    await sendSignal(capture, 'again', 'execute-snapshot', ['a'], 'id > 395');
    await capture.admin.query('COMMIT');
    await capture.until(() => rowsRead(capture, 'a').includes(400), 'the request after the stop');
    assert.ok(rowsRead(capture, 'a').length < 400);
  });
});

test('MySQL stop signals inside the last window do not cancel the next snapshot', { skip: !host }, async () => {
  await withCapture(snapshotTables(2), snapshotOptions(), async (capture) => {
    const lock = await mysql.createConnection({ ...connection, ssl: { rejectUnauthorized: false }, database: capture.database });
    try {
      capture.start();
      await delay(800);
      await lock.query('LOCK TABLES a WRITE');
      await sendSignal(capture, 'one', 'execute-snapshot', ['a']);
      await delay(400);
      await sendSignal(capture, 'stop', 'stop-snapshot', ['.*']);
      await delay(300);
      await lock.query('UNLOCK TABLES');
      await capture.until(() => rowsRead(capture, 'a').length === 2, 'the open chunk');
      await delay(300);
      await sendSignal(capture, 'two', 'execute-snapshot', ['b']);
      await capture.until(() => rowsRead(capture, 'b').length === 5, 'the snapshot after the stop');
    } finally {
      await lock.end();
    }
  });
});

test('MySQL signals wait for a lost connection', { skip: !host }, async (t) => {
  let refuse = false;
  const proxy = createServer((socket) => {
    if (refuse) return socket.destroy();
    const server = connect(connection.port, connection.host);
    socket.pipe(server).pipe(socket);
    for (const [side, opposite] of [[socket, server], [server, socket]]) {
      side.on('error', () => undefined);
      side.on('close', () => opposite.destroy());
    }
  });
  await new Promise((resolve) => proxy.listen(0, '127.0.0.1', resolve));
  t.after(() => proxy.close());
  await withCapture(snapshotTables(), snapshotOptions({
    connection: { ...connection, port: proxy.address().port }, reconnect: { initialDelayMs: 100, maxDelayMs: 200 },
  }), async (capture) => {
    capture.start();
    await delay(800);
    refuse = true;
    await sendSignal(capture, 'one', 'execute-snapshot', ['a']);
    await delay(400);
    refuse = false;
    await capture.until(() => rowsRead(capture, 'a').length === 6, 'the snapshot');
  });
});

test('MySQL stops at a snapshot row it cannot convert instead of waiting forever', { skip: !host }, async (t) => {
  const warnings = snapshotWarnings(t);
  const customConverters = [{
    configure() {},
    converterFor(field, registration) {
      if (field.name() !== 'v') return;
      registration.register(Schema.primitive('string', { optional: true }), (value) => {
        if (value === 'bad') throw new Error('cannot convert');
        return value;
      });
    },
  }];
  await withCapture(snapshotTables(), snapshotOptions({ customConverters }), async (capture) => {
    await capture.admin.query("UPDATE a SET v = 'bad' WHERE id = 4");
    capture.start();
    await delay(800);
    await sendSignal(capture, 'one', 'execute-snapshot', ['a']);
    await assert.rejects(capture.until(() => false, 'the error'), /Could not convert column v/);
    await assert.rejects(capture.stop(), /Could not convert column v/);
    assert.deepEqual(rowsRead(capture, 'a'), [1, 2]);
    assert.deepEqual(warnings, []);
  });
});
