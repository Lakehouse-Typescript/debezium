import assert from 'node:assert/strict';
import { createServer } from 'node:net';
import test, { after } from 'node:test';
import { Kafka } from 'kafkajs';
import { normalizeCockroachDbConnectorOptions } from '../dist/cockroachdb/config.js';
import { CockroachDbSourceConnector } from '../dist/cockroachdb/index.js';
import { StoredOffsetStore } from '../scripts/fixtures/stored-offsets.mjs';

const COLUMN_DEFAULTS = { type: 'text', udt: 'text', nullable: true };
const servers = new Set();
after(() => Promise.all([...servers].map((server) => server.close())));

async function until(condition, message = 'condition was not met in time', timeout = 15_000) {
  const deadline = performance.now() + timeout;
  while (!await condition()) {
    if (performance.now() > deadline) assert.fail(message);
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

function compareHlc(first, second) {
  const [left, right] = [first, second].map((value) => {
    const [wall, logical = '0'] = value.split('.');
    return BigInt(wall) * 10_000_000_000n + BigInt(logical);
  });
  return left < right ? -1 : left > right ? 1 : 0;
}

// CockroachDB at the PostgreSQL wire protocol. Changefeeds behave as CockroachDB documents them: an initial scan reads
// the rows at the cursor, later changes follow with their commit timestamp in source.ts_hlc, a resolved timestamp ends
// the scan, initial_scan = 'only' excludes resolved, updated, and diff, and an expired cursor is refused.
class FakeCockroach {
  clock = 1_700_000_000_000_000_000n;
  tables = [];
  changes = [];
  statements = [];
  queries = [];
  feeds = [];
  jobs = [];
  sockets = new Set();
  expiredBefore = '0';
  jobsVisible = true;

  static async start(kafka = null) {
    const database = new FakeCockroach();
    database.kafka = kafka;
    database.server = createServer((socket) => database.accept(socket));
    await new Promise((resolve) => database.server.listen(0, '127.0.0.1', resolve));
    servers.add(database);
    return database;
  }

  async close() {
    servers.delete(this);
    this.server.close();
    this.disconnect();
  }

  get port() {
    return this.server.address().port;
  }

  now() {
    return `${this.clock}.0000000000`;
  }

  tick() {
    this.clock += 1_000_000n;
    return this.now();
  }

  table(name, columns, options = {}) {
    const table = {
      schema: 'public',
      name,
      type: 'BASE TABLE',
      primaryKey: [columns[0].name],
      ...options,
      columns: columns.map((column) => ({ ...COLUMN_DEFAULTS, ...column })),
    };
    this.tables.push(table);
    return table;
  }

  write(table, key, after) {
    const id = JSON.stringify(key);
    const previous = this.changes.findLast((change) => change.table === table && change.id === id)?.after ?? null;
    const change = { table, id, key, before: previous, after, ts: this.tick() };
    this.changes.push(change);
    for (const feed of this.feeds) feed.change(change);
    return change;
  }

  // Lets every changefeed report that it has sent all changes up to now.
  resolve() {
    const resolved = this.tick();
    for (const feed of this.feeds) feed.resolved(resolved);
    return resolved;
  }

  disconnect() {
    for (const socket of this.sockets) socket.destroy();
  }

  accept(socket) {
    this.sockets.add(socket);
    socket.on('error', () => undefined);
    socket.on('close', () => {
      this.sockets.delete(socket);
      this.feeds = this.feeds.filter((feed) => feed.socket !== socket);
    });
    let buffer = Buffer.alloc(0);
    let started = false;
    let parsed = '';
    let values = [];
    socket.on('data', (chunk) => {
      buffer = Buffer.concat([buffer, chunk]);
      while (buffer.length >= (started ? 5 : 4)) {
        const length = buffer.readInt32BE(started ? 1 : 0) + (started ? 1 : 0);
        if (buffer.length < length) return;
        const message = buffer.subarray(0, length);
        buffer = buffer.subarray(length);
        if (!started) {
          started = true;
          socket.write(Buffer.concat([frame('R', int32(0)), READY]));
          continue;
        }
        const type = String.fromCharCode(message[0]);
        if (type === 'Q') this.execute(socket, message.toString('utf8', 5, length - 1), [], true);
        if (type === 'P') parsed = message.toString('utf8', message.indexOf(0, 5) + 1).split('\0', 1)[0];
        if (type === 'B') values = bindValues(message);
        if (type === 'E') this.execute(socket, parsed, values, false);
        if (type === 'S') socket.write(READY);
      }
    });
  }

  execute(socket, sql, values, simple) {
    const ready = simple ? [READY] : [];
    try {
      this.queries.push(sql);
      if (/^\s*CREATE CHANGEFEED/.test(sql)) {
        this.createChangefeed(socket, sql);
        return;
      }
      const rows = this.select(sql, values);
      const names = Object.keys(rows[0] ?? { none: null });
      socket.write(Buffer.concat([
        ...(simple ? [] : [frame('1'), frame('2')]),
        rowDescription(names.map((name) => [name, 25])),
        ...rows.map((row) => dataRow(names.map((name) => row[name] === null ? null : String(row[name])))),
        frame('C', cstring(`SELECT ${rows.length}`)),
        ...ready,
      ]));
    } catch (error) {
      if (error.code === undefined) throw error;
      socket.write(Buffer.concat([
        frame('E', cstring('SERROR'), cstring(`C${error.code}`), cstring(`M${error.message}`), Buffer.from([0])),
        ...ready,
      ]));
    }
  }

  select(sql, values) {
    if (/^SET /.test(sql)) return [];
    if (sql.includes('cluster_logical_timestamp()')) return [{ position: this.now() }];
    if (sql.includes('SHOW CHANGEFEED JOBS')) {
      if (!this.jobsVisible) throw sqlError('42501', 'user does not have permission to list jobs');
      const ids = /job_id IN \(([^)]*)\)/.exec(sql)?.[1].split(', ');
      return this.jobs
        .filter((job) => ids === undefined ? ['running', 'paused', 'pause-requested'].includes(job.status) : ids.includes(job.job_id))
        .map(({ job_id, status, description, error }) => ({ job_id, status, description, error }));
    }
    assert.deepEqual(values, ['app']);
    if (sql.includes('information_schema.table_constraints')) {
      return this.tables.flatMap((table) => table.primaryKey.map((name, index) => ({
        table_schema: table.schema, table_name: table.name, column_name: name, ordinal_position: index + 1,
      })));
    }
    assert.match(sql, /information_schema\.columns/);
    return this.tables
      .filter((table) => !sql.includes("table_type = 'BASE TABLE'") || table.type === 'BASE TABLE')
      .flatMap((table) => table.columns.map((column, index) => ({
        table_schema: table.schema,
        table_name: table.name,
        column_name: column.name,
        data_type: column.type,
        udt_name: column.udt,
        is_nullable: column.nullable ? 'YES' : 'NO',
        numeric_scale: null,
        ordinal_position: index + 1,
      })));
  }

  createChangefeed(socket, sql) {
    const statement = /^CREATE CHANGEFEED FOR TABLE (.+?)(?: INTO '((?:[^']|'')*)')? WITH (.*)$/s.exec(sql);
    if (statement === null) throw sqlError('42601', `syntax error: ${sql}`);
    const [, targets, sink, optionText] = statement;
    const options = new Map();
    for (let rest = optionText; rest.length > 0;) {
      const option = /^([a-z_]+)(?:\s*=\s*'((?:[^']|'')*)')?(?:, |$)/.exec(rest);
      if (option === null || options.has(option[1])) throw sqlError('42601', `at or near "${rest}": syntax error`);
      options.set(option[1], option[2]?.replaceAll("''", "'") ?? null);
      rest = rest.slice(option[0].length);
    }
    this.statements.push({ sql, options });
    for (const name of ['resolved', 'updated', 'diff']) {
      if (options.get('initial_scan') === 'only' && options.has(name)) {
        throw sqlError('22023', `cannot specify both initial_scan='only' and ${name}`);
      }
    }
    const tables = targets.split(', ').map((target) => {
      const [, schema, name] = target.split('.').map((part) => part.slice(1, -1));
      const table = this.tables.find((candidate) => candidate.schema === schema && candidate.name === name);
      if (table === undefined) throw sqlError('42P01', `relation "${name}" does not exist`);
      if (table.type !== 'BASE TABLE') throw sqlError('42809', `CHANGEFEED cannot target views: ${name}`);
      return table;
    });
    const cursor = options.get('cursor') ?? this.now();
    const expired = compareHlc(cursor, this.expiredBefore) < 0
      ? `batch timestamp ${cursor} must be after replica GC threshold ${this.expiredBefore}`
      : null;
    if (sink === undefined) {
      if (expired !== null) throw sqlError('XXUUU', expired);
      socket.write(rowDescription([['table', 25], ['key', 17], ['value', 17]]));
      const feed = new Changefeed(this, tables, options, (table, key, value) => {
        socket.write(dataRow([table?.name ?? null, bytea(key), bytea(value)]));
      });
      feed.socket = socket;
      this.feeds.push(feed);
      feed.start(cursor);
      if (options.get('initial_scan') === 'only') {
        this.feeds.pop();
        socket.write(Buffer.concat([frame('C', cstring('CREATE CHANGEFEED')), READY]));
      }
      return;
    }
    // Kafka feeds report an expired cursor through the state of the job.
    const job = {
      job_id: String(900_000_000_000_000_001n + BigInt(this.jobs.length)),
      status: expired !== null ? 'failed' : options.get('initial_scan') === 'only' ? 'succeeded' : 'running',
      error: expired ?? '',
      description: `CREATE CHANGEFEED FOR TABLE ${tables.map((table) => `app.${table.schema}.${table.name}`).join(', ')} ` +
        `INTO '${sink}' WITH OPTIONS (${optionText})`,
    };
    this.jobs.push(job);
    const prefix = decodeURIComponent(/topic_prefix=([^&]*)/.exec(sink)[1]);
    if (expired === null) {
      const topicOf = (table) => `${prefix}app.${table.schema}.${table.name}`;
      const feed = new Changefeed(this, tables, options, (table, key, value) => {
        if (table !== null) this.kafka.append(topicOf(table), key, value);
        else for (const target of tables) this.kafka.appendToAll(topicOf(target), value);
      });
      feed.job = job;
      for (const table of tables) this.kafka.topic(topicOf(table));
      feed.start(cursor);
      if (job.status === 'running') this.feeds.push(feed);
    }
    socket.write(Buffer.concat([
      rowDescription([['job_id', 20]]), dataRow([job.job_id]), frame('C', cstring('CREATE CHANGEFEED')), READY,
    ]));
  }

  cancel(job) {
    job.status = 'canceled';
    this.feeds = this.feeds.filter((feed) => feed.job !== job);
  }
}

class Changefeed {
  constructor(database, tables, options, emit) {
    Object.assign(this, { database, tables, options, emit });
  }

  start(cursor) {
    const scans = this.options.get('initial_scan') !== 'no';
    if (scans) {
      const rows = new Map();
      for (const change of this.database.changes) {
        if (this.tables.includes(change.table) && compareHlc(change.ts, cursor) <= 0) {
          rows.set(`${change.table.name}${change.id}`, change);
        }
      }
      for (const change of rows.values()) if (change.after !== null) this.change({ ...change, before: null, ts: cursor });
    }
    if (this.options.get('initial_scan') === 'only') return;
    for (const change of this.database.changes) if (compareHlc(change.ts, cursor) > 0) this.change(change);
  }

  change(change) {
    if (!this.tables.includes(change.table)) return;
    const json = (row) => row === null ? 'null' : typeof row === 'string' ? row : JSON.stringify(row);
    const diff = this.options.has('diff');
    const operation = change.after === null ? 'd' : diff && change.before !== null ? 'u' : 'c';
    const source = {
      changefeed_sink: 'sinkless buffer', database_name: 'app', schema_name: change.table.schema, table_name: change.table.name,
      ...(this.options.has('updated') ? { ts_hlc: change.ts, ts_ns: Number(change.ts.split('.')[0]) } : {}),
    };
    this.emit(change.table, change.id, `{"after": ${json(change.after)}, ${diff ? `"before": ${json(change.before)}, ` : ''}` +
      `"op": "${change.op ?? operation}", "source": ${JSON.stringify(source)}, "ts_ns": 1745525261013511000}`);
  }

  resolved(timestamp) {
    this.emit(null, null, JSON.stringify({ resolved: timestamp }));
  }
}

function sqlError(code, message) {
  return Object.assign(new Error(message), { code });
}

function int32(value) {
  const buffer = Buffer.alloc(4);
  buffer.writeInt32BE(value);
  return buffer;
}

function int16(value) {
  const buffer = Buffer.alloc(2);
  buffer.writeInt16BE(value);
  return buffer;
}

function cstring(value) {
  return Buffer.from(`${value}\0`);
}

function frame(type, ...parts) {
  const body = Buffer.concat(parts);
  return Buffer.concat([Buffer.from(type), int32(body.length + 4), body]);
}

const READY = frame('Z', Buffer.from('I'));

function rowDescription(fields) {
  return frame('T', int16(fields.length), ...fields.flatMap(([name, oid]) => [
    cstring(name), int32(0), int16(0), int32(oid), int16(-1), int32(-1), int16(0),
  ]));
}

function dataRow(values) {
  return frame('D', int16(values.length), ...values.flatMap((value) => value === null
    ? [int32(-1)]
    : [int32(Buffer.byteLength(value)), Buffer.from(value)]));
}

function bytea(value) {
  return value === null ? null : `\\x${Buffer.from(value).toString('hex')}`;
}

function bindValues(message) {
  let position = message.indexOf(0, message.indexOf(0, 5) + 1) + 1;
  const formats = message.readInt16BE(position);
  position += 2 + formats * 2;
  const count = message.readInt16BE(position);
  position += 2;
  return Array.from({ length: count }, () => {
    const length = message.readInt32BE(position);
    position += 4;
    if (length < 0) return null;
    position += length;
    return message.toString('utf8', position - length, position);
  });
}

// Kafka at the boundary of the KafkaJS consumer and admin clients.
class FakeKafka {
  topics = new Map();
  groupOffsets = new Map();
  partitions = 1;
  consumers = 0;

  topic(name) {
    if (!this.topics.has(name)) this.topics.set(name, Array.from({ length: this.partitions }, () => []));
    return this.topics.get(name);
  }

  append(topic, key, value, partition = key === null ? 0 : Number(/\d+/.exec(key)?.[0] ?? 0) % this.partitions) {
    const messages = this.topic(topic)[partition];
    messages.push({
      offset: String(messages.length),
      key: key === null ? null : Buffer.from(key),
      value: value === null ? null : Buffer.from(value),
    });
  }

  appendToAll(topic, value) {
    for (let partition = 0; partition < this.topic(topic).length; partition++) this.append(topic, null, value, partition);
  }

  install() {
    Kafka.prototype.consumer = () => this.consumer();
    Kafka.prototype.admin = () => ({
      connect: async () => undefined,
      disconnect: async () => undefined,
      fetchTopicOffsets: async (topic) => this.topic(topic).map((messages, partition) => ({
        partition, offset: String(messages.length), low: '0', high: String(messages.length),
      })),
    });
  }

  consumer() {
    const listeners = new Map();
    const positions = new Map();
    let subscribed = [];
    let fromBeginning = false;
    let running = false;
    let loop = Promise.resolve();
    const consumer = {
      events: { GROUP_JOIN: 'consumer.group_join', CRASH: 'consumer.crash' },
      on: (name, listener) => { listeners.set(name, listener); },
      connect: async () => { this.consumers += 1; },
      subscribe: async (options) => { subscribed = options.topics; fromBeginning = options.fromBeginning; },
      seek: ({ topic, partition, offset }) => { positions.set(`${topic}:${partition}`, Number(offset)); },
      commitOffsets: async (offsets) => {
        for (const { topic, partition, offset } of offsets) this.groupOffsets.set(`${topic}:${partition}`, Number(offset));
      },
      run: async ({ eachMessage }) => {
        const all = subscribed.flatMap((topic) => this.topic(topic).map((_, partition) => ({ topic, partition })));
        for (const { topic, partition } of all) {
          const key = `${topic}:${partition}`;
          positions.set(key, this.groupOffsets.get(key) ?? (fromBeginning ? 0 : this.topic(topic)[partition].length));
        }
        const memberAssignment = {};
        for (const { topic, partition } of all) (memberAssignment[topic] ??= []).push(partition);
        listeners.get('consumer.group_join')?.({ payload: { memberAssignment } });
        running = true;
        loop = (async () => {
          while (running) {
            for (const { topic, partition } of all) {
              const key = `${topic}:${partition}`;
              const message = this.topic(topic)[partition][positions.get(key)];
              if (message === undefined || !running) continue;
              try {
                await eachMessage({ topic, partition, message, heartbeat: async () => undefined, pause: () => () => undefined });
                positions.set(key, positions.get(key) + 1);
              } catch {
                // KafkaJS repeats a message whose handler failed.
              }
            }
            await new Promise((resolve) => setTimeout(resolve, 2));
          }
        })();
      },
      stop: async () => { running = false; },
      disconnect: async () => { running = false; },
    };
    return consumer;
  }
}

class Capture {
  records = [];
  failure = null;

  constructor(database, options = {}, store = new StoredOffsetStore()) {
    this.database = database;
    this.store = store;
    this.options = {
      connection: { host: '127.0.0.1', port: database.port, database: 'app', user: 'root' },
      topicPrefix: 'server',
      sinkType: 'sinkless',
      ...options,
    };
  }

  async start(afterBatch = () => undefined) {
    this.connector = new CockroachDbSourceConnector(this.options);
    this.controller = new AbortController();
    this.connector.start({}, {});
    this.task = this.connector.taskFactory().create();
    await this.task.start({}, {
      config: {}, offsets: this.store, sourceOffsets: this.store, signal: this.controller.signal,
      requestTaskReconfiguration() {}, raiseError: (error) => { this.failure ??= error; },
    });
    this.loop = this.poll(afterBatch).catch((error) => { this.failure ??= error; });
    return this;
  }

  // Delivers batches the way SourceWorker does.
  async poll(afterBatch) {
    while (!this.controller.signal.aborted) {
      const batch = await this.task.poll();
      if (batch === null) {
        if (this.task.isFinished()) return;
        continue;
      }
      if (this.controller.signal.aborted) return;
      this.records.push(...batch);
      if (await afterBatch(batch) === 'crash') {
        this.controller.abort();
        return;
      }
      for (const record of batch) await this.task.commitRecord?.(record);
      await this.store.commitBatch(batch.map((record) => ({ partition: record.sourcePartition, offset: record.sourceOffset })));
      await this.task.commit?.();
    }
  }

  async waitFor(count, timeout) {
    await until(() => this.failure !== null || this.records.length >= count, `expected ${count} records`, timeout)
      .catch((error) => { throw new Error(`${error.message}, got ${this.records.length}`); });
    if (this.failure !== null) throw this.failure;
    return this.records;
  }

  offset() {
    return this.store.getOffset({ server: 'server' });
  }

  async stop() {
    this.controller.abort();
    await this.connector.stop();
    await this.loop;
  }

  async restart(options = this.options) {
    await this.stop();
    return new Capture(this.database, options, this.store).start();
  }

  events() {
    return this.records.map(describe);
  }
}

function describe(record) {
  if (record.value === null) return `tombstone ${record.key.get(record.key.schema.fields[0].name)}`;
  const row = record.value.get('after');
  const id = record.key.get(record.key.schema.fields[0].name);
  return row === null ? `${record.value.get('op')} ${id}` : `${record.value.get('op')} ${id} ${row.get('name')}`;
}

const ITEM_COLUMNS = [{ name: 'id', type: 'bigint', udt: 'int8', nullable: false }, { name: 'name' }];

function writeItem(database, table, id, name) {
  return database.write(table, { id }, name === null ? null : { id, name });
}

test('CockroachDB scan rows are reads, later changes keep their operation, and updates have no invented before image', async (t) => {
  const database = await FakeCockroach.start();
  const items = database.table('items', ITEM_COLUMNS);
  writeItem(database, items, 1, 'one');
  const capture = await new Capture(database, { includeUpdated: true }).start();
  t.after(() => capture.stop());
  await capture.waitFor(1);
  // The scan phase lasts until the first resolved timestamp, but this row is no part of the scan.
  const change = writeItem(database, items, 2, 'two');
  database.resolve();
  database.write(items, { id: 1 }, { id: 1, name: 'uno' }).op = 'u';
  writeItem(database, items, 2, null);
  const records = await capture.waitFor(5);
  assert.deepEqual(capture.events(), ['r 1 one', 'c 2 two', 'c 1 uno', 'd 2', 'tombstone 2']);
  assert.equal(records[0].value.get('source').get('snapshot'), 'true');
  assert.equal(records[1].value.get('source').get('ts_hlc'), change.ts);
  assert.equal(records[1].value.get('source').get('ts_ns'), BigInt(change.ts.split('.')[0]));
  assert.equal(records[2].value.get('before'), null);
  assert.equal(records[3].value.get('before'), null);
});

test('CockroachDB captures tables but not views', async (t) => {
  const database = await FakeCockroach.start();
  const items = database.table('items', ITEM_COLUMNS);
  database.table('item_names', [{ name: 'name' }], { type: 'VIEW', primaryKey: [] });
  database.table('geometry_columns', [{ name: 'type' }], { schema: 'pg_extension', type: 'SYSTEM VIEW', primaryKey: [] });
  writeItem(database, items, 1, 'one');
  const capture = await new Capture(database).start();
  t.after(() => capture.stop());
  await capture.waitFor(1);
  assert.deepEqual(capture.events(), ['r 1 one']);
});

test('CockroachDB initial_only reads all rows once and finishes', async () => {
  const database = await FakeCockroach.start();
  const items = database.table('items', ITEM_COLUMNS);
  for (let id = 1; id <= 3; id++) writeItem(database, items, id, `item ${id}`);
  const options = { snapshotMode: 'initial_only', includeUpdated: true, includeDiff: true };
  const first = await new Capture(database, options).start();
  await first.loop;
  assert.equal(first.failure, null);
  assert.deepEqual(first.events(), ['r 1 item 1', 'r 2 item 2', 'r 3 item 3']);
  const second = await first.restart();
  await second.loop;
  assert.equal(second.failure, null);
  assert.deepEqual(second.events(), []);
  assert.equal(database.statements.length, 1);

  // A crash before the last row must not mark the snapshot as finished.
  const interrupted = await new Capture(database, options).start(() => 'crash');
  await interrupted.loop;
  assert.equal(interrupted.records.length > 0, true);
  const repeated = await interrupted.restart();
  await repeated.loop;
  assert.deepEqual(repeated.events(), ['r 1 item 1', 'r 2 item 2', 'r 3 item 3']);
});

test('CockroachDB slows the changefeed down when the sink cannot keep up', async (t) => {
  const database = await FakeCockroach.start();
  const items = database.table('items', ITEM_COLUMNS);
  const name = 'x'.repeat(1_000);
  for (let id = 1; id <= 20_000; id++) {
    database.changes.push({ table: items, id: `{"id":${id}}`, before: null, after: { id, name }, ts: database.now() });
  }
  let open;
  const gate = new Promise((resolve) => { open = resolve; });
  const capture = await new Capture(database).start(() => gate);
  t.after(() => capture.stop());
  await capture.waitFor(1);
  const { socket } = database.feeds[0];
  let unsent = -1;
  while (unsent !== socket.writableLength && !capture.task.isFinished()) {
    unsent = socket.writableLength;
    await new Promise((resolve) => setTimeout(resolve, 1_000));
  }
  assert.equal(capture.task.isFinished(), false, 'the connector failed because the sink is slow');
  assert.ok(unsent > 1_000_000, 'the connector read all rows into memory');
  open();
  const records = await capture.waitFor(20_000, 60_000);
  assert.equal(new Set(records.map((record) => record.key.get('id'))).size, 20_000);
});

test('CockroachDB reconnects after a broken connection and repeats nothing', async (t) => {
  const database = await FakeCockroach.start();
  const items = database.table('items', ITEM_COLUMNS);
  writeItem(database, items, 1, 'one');
  const capture = await new Capture(database).start();
  t.after(() => capture.stop());
  await capture.waitFor(1);
  const resolved = database.resolve();
  writeItem(database, items, 1, 'two');
  writeItem(database, items, 1, 'three');
  await capture.waitFor(3);
  database.disconnect();
  await until(() => database.feeds.length === 0);
  writeItem(database, items, 2, 'four');
  await capture.waitFor(4);
  writeItem(database, items, 3, 'five');
  await capture.waitFor(5);
  assert.deepEqual(capture.events(), ['r 1 one', 'c 1 two', 'c 1 three', 'c 2 four', 'c 3 five']);
  assert.equal(database.statements[1].options.get('cursor'), resolved);
  assert.equal(database.statements[1].options.get('initial_scan'), 'no');
});

test('CockroachDB delivers changes that were made while it was stopped before the first resolved timestamp', async (t) => {
  const database = await FakeCockroach.start();
  const items = database.table('items', ITEM_COLUMNS);
  writeItem(database, items, 1, 'old');
  const first = await new Capture(database, { snapshotMode: 'no_data' }).start();
  await until(() => database.feeds.length === 1);
  await first.stop();
  await until(() => database.feeds.length === 0);
  writeItem(database, items, 2, 'missed');
  const second = await first.restart();
  t.after(() => second.stop());
  await second.waitFor(1);
  assert.deepEqual(second.events(), ['c 2 missed']);
});

test('CockroachDB delivers deletes that were made after an interrupted snapshot', async (t) => {
  const database = await FakeCockroach.start();
  const items = database.table('items', ITEM_COLUMNS);
  writeItem(database, items, 1, 'one');
  writeItem(database, items, 2, 'two');
  const first = await new Capture(database).start();
  await first.waitFor(2);
  await until(async () => await first.offset() !== null);
  await first.stop();
  await until(() => database.feeds.length === 0);
  writeItem(database, items, 1, null);
  const second = await first.restart();
  t.after(() => second.stop());
  await second.waitFor(4);
  assert.deepEqual(second.events(), ['r 1 one', 'r 2 two', 'd 1', 'tombstone 1']);
});

test('CockroachDB saves resolved timestamps while the captured tables are quiet', async (t) => {
  const database = await FakeCockroach.start();
  const items = database.table('items', ITEM_COLUMNS);
  writeItem(database, items, 1, 'one');
  const capture = await new Capture(database).start();
  t.after(() => capture.stop());
  await capture.waitFor(1);
  await new Promise((resolve) => setTimeout(resolve, 50));
  let resolved = database.resolve();
  await until(() => [...capture.store.offsets.values()][0].offset['offset.cursor'] === resolved, 'the cursor was not saved');
  const realNow = Date.now;
  t.mock.method(Date, 'now', () => realNow() + 60_000);
  resolved = database.resolve();
  await until(() => [...capture.store.offsets.values()][0].offset['offset.cursor'] === resolved, 'the cursor was not saved again');
  assert.equal(capture.records.length, 1);
});

test('CockroachDB keeps the time of a relative cursor when it reconnects', async (t) => {
  const database = await FakeCockroach.start();
  database.table('items', ITEM_COLUMNS);
  const before = BigInt(Date.now()) * 1_000_000n;
  const capture = await new Capture(database, { snapshotMode: 'no_data', initialCursor: '-1h30m' }).start();
  t.after(() => capture.stop());
  await until(() => database.statements.length === 1, 'the changefeed did not start');
  database.disconnect();
  await until(() => database.statements.length === 2, 'the changefeed did not start again');
  const [first, second] = database.statements.map((statement) => statement.options.get('cursor'));
  assert.equal(second, first);
  const ago = before - BigInt(first.split('.')[0]);
  assert.ok(ago <= 5_400_000_000_000n && ago > 5_340_000_000_000n, `the cursor is ${ago} ns in the past`);
  const { initialCursor } = normalizeCockroachDbConnectorOptions({ ...capture.options, initialCursor: '-1.5m250us' });
  assert.ok(BigInt(Date.now()) * 1_000_000n - BigInt(initialCursor.split('.')[0]) - 90_000_250_000n < 60_000_000_000n);
  assert.throws(() => normalizeCockroachDbConnectorOptions({ ...capture.options, initialCursor: '-1 day' }), /'-1 day' is not valid.*-1h30m/);
});

test('CockroachDB reports an expired cursor and starts over only when the mode allows it', async (t) => {
  const database = await FakeCockroach.start();
  const items = database.table('items', ITEM_COLUMNS);
  writeItem(database, items, 1, 'one');
  const first = await new Capture(database).start();
  await first.waitFor(1);
  database.resolve();
  writeItem(database, items, 2, 'two');
  await first.waitFor(2);
  await first.stop();
  database.expiredBefore = database.tick();
  const refused = await first.restart();
  await refused.loop;
  assert.match(refused.failure.message, /must be after replica GC threshold/);
  const recovered = await refused.restart({ ...first.options, snapshotMode: 'when_needed' });
  t.after(() => recovered.stop());
  await recovered.waitFor(2);
  assert.deepEqual(recovered.events(), ['r 1 one', 'r 2 two']);
});

test('CockroachDB emits rows whose columns differ from the current table', async (t) => {
  const database = await FakeCockroach.start();
  const items = database.table('items', [
    ...ITEM_COLUMNS,
    { name: 'crdb_internal_id_shard_16', type: 'integer', udt: 'int4', nullable: false },
    { name: 'doubled', type: 'bigint', udt: 'int8', nullable: false },
    { name: 'note' },
  ], { primaryKey: ['crdb_internal_id_shard_16', 'id'] });
  const capture = await new Capture(database).start();
  t.after(() => capture.stop());
  await until(() => database.feeds.length === 1);
  // Changefeeds omit virtual computed columns and the shard column of hash-sharded keys.
  database.write(items, { id: 1 }, { id: 1, name: 'one', note: 'a' });
  database.write(items, { id: 2 }, { id: 2, name: 'two', note: 'b' });
  await capture.waitFor(2);
  const queries = database.queries.length;
  database.write(items, { id: 3 }, { id: 3, name: 'three', note: 'c' });
  await capture.waitFor(3);
  assert.equal(database.queries.length, queries, 'every row reloads the table definition');

  // The row left before the column was dropped, the definition is loaded after.
  items.columns = items.columns.filter((column) => column.name !== 'note');
  items.columns.push({ ...COLUMN_DEFAULTS, name: 'added' });
  database.write(items, { id: 4 }, { id: 4, name: 'four' });
  database.write(items, { id: 5 }, { id: 5, name: 'five', note: 'e' });
  database.write(items, { id: 6 }, { id: 6, name: 'six', added: 'f' });
  writeItem(database, items, 6, null);
  const records = await capture.waitFor(8);
  assert.deepEqual(records.map(describe), [
    'c 1 one', 'c 2 two', 'c 3 three', 'c 4 four', 'c 5 five', 'c 6 six', 'd 6', 'tombstone 6',
  ]);
  const fields = (record) => record.value.get('after').schema.fields.map((field) => field.name);
  assert.deepEqual(fields(records[0]), ['id', 'name', 'note']);
  assert.deepEqual(fields(records[3]), ['id', 'name']);
  assert.equal(records[4].value.get('after').get('note'), 'e');
  assert.equal(records[5].value.get('after').get('added'), 'f');
  assert.deepEqual(records[6].key.schema.fields.map((field) => field.name), ['id']);
});

test('CockroachDB follows a column type change that keeps the column name', async (t) => {
  const database = await FakeCockroach.start();
  const items = database.table('items', [ITEM_COLUMNS[0], { name: 'name', type: 'integer', udt: 'int4' }]);
  const capture = await new Capture(database).start();
  t.after(() => capture.stop());
  await until(() => database.feeds.length === 1);
  database.write(items, { id: 1 }, { id: 1, name: 5 });
  await capture.waitFor(1);
  items.columns[1] = { ...COLUMN_DEFAULTS, name: 'name' };
  database.write(items, { id: 1 }, { id: 1, name: 'five' });
  const records = await capture.waitFor(2);
  assert.equal(records[1].value.get('after').get('name'), 'five');
});

test('CockroachDB stops instead of dropping a row that it cannot assign to a table', async (t) => {
  const database = await FakeCockroach.start();
  const items = database.table('items', ITEM_COLUMNS);
  const capture = await new Capture(database).start();
  t.after(() => capture.stop());
  await until(() => database.feeds.length === 1);
  database.feeds[0].emit({ name: 'other' }, '{"id":1}', '{"after": {"id": 1, "name": "lost"}, "op": "c"}');
  writeItem(database, items, 2, 'two');
  await until(() => capture.failure !== null, 'the row was dropped without an error');
  assert.match(capture.failure.message, /belongs to no captured table: other/);
});

test('CockroachDB passes extra changefeed options as valid SQL', async (t) => {
  const database = await FakeCockroach.start();
  writeItem(database, database.table('items', ITEM_COLUMNS), 1, 'one');
  const capture = await new Capture(database, {
    sinkOptions: "min_checkpoint_frequency=5s, on_error='pause', note='it''s, fine',ignore_disable_changefeed_replication, split_column_families",
  }).start();
  t.after(() => capture.stop());
  await capture.waitFor(1);
  const { options } = database.statements[0];
  assert.equal(options.get('min_checkpoint_frequency'), '5s');
  assert.equal(options.get('on_error'), 'pause');
  assert.equal(options.get('note'), "it's, fine");
  assert.equal(options.get('ignore_disable_changefeed_replication'), null);
  assert.equal(options.has('split_column_families'), false);
  assert.throws(() => new CockroachDbSourceConnector({ ...capture.options, sinkOptions: 'cursor=1' }), /must not set cursor/);
});

test('CockroachDB writes heartbeats to the topic that Debezium documents', async (t) => {
  const database = await FakeCockroach.start();
  database.table('items', ITEM_COLUMNS);
  const capture = await new Capture(database, { heartbeatIntervalMs: 1 }).start();
  t.after(() => capture.stop());
  await until(() => database.feeds.length === 1);
  const resolved = database.resolve();
  const [record] = await capture.waitFor(1);
  assert.equal(record.topic, '__debezium-heartbeat.server');
  assert.equal(record.key.get('serverName'), 'server');
  assert.equal(record.sourceOffset['offset.cursor'], resolved);
});

async function startKafka(partitions = 1) {
  const kafka = new FakeKafka();
  kafka.partitions = partitions;
  kafka.install();
  const database = await FakeCockroach.start(kafka);
  return { kafka, database };
}

const KAFKA_OPTIONS = { sinkType: 'kafka', sinkUri: 'kafka://broker:9092' };

test('CockroachDB Kafka cursor stays at the slowest partition', async (t) => {
  const { kafka, database } = await startKafka(2);
  const items = database.table('items', ITEM_COLUMNS);
  writeItem(database, items, 1, 'one');
  writeItem(database, items, 2, 'two');
  const first = await new Capture(database, KAFKA_OPTIONS).start();
  await first.waitFor(2);
  const low = database.resolve();
  await first.waitFor(2);
  const topic = 'server.app.public.items';
  // Partition 0 has reported a later timestamp, but partition 1 still lacks a change from before it.
  const late = database.tick();
  const high = database.tick();
  kafka.append(topic, null, JSON.stringify({ resolved: high }), 0);
  writeItem(database, items, 4, 'four');
  await first.waitFor(3);
  assert.equal((await first.offset())['offset.cursor'], low);
  assert.equal((await first.offset()).snapshot_completed, 'true');
  await first.stop();

  // The job ends before it can write the late change, so a new job has to deliver it.
  database.cancel(database.jobs[0]);
  database.changes.push({ table: items, id: '{"id":3}', key: { id: 3 }, before: null, after: { id: 3, name: 'three' }, ts: late });
  const second = await first.restart();
  t.after(() => second.stop());
  await second.waitFor(2);
  assert.equal(database.statements[1].options.get('cursor'), low);
  assert.deepEqual(second.events().sort(), ['c 3 three', 'c 4 four']);
});

test('CockroachDB Kafka snapshot ends only after every changefeed finished its scan', async (t) => {
  const { database } = await startKafka();
  const items = database.table('items', ITEM_COLUMNS);
  const orders = database.table('orders', ITEM_COLUMNS);
  writeItem(database, items, 1, 'item');
  writeItem(database, orders, 1, 'order');
  const capture = await new Capture(database, { ...KAFKA_OPTIONS, maxTablesPerChangefeed: 1 }).start();
  t.after(() => capture.stop());
  await capture.waitFor(2);
  assert.equal(database.statements.length, 2);
  database.feeds.find((feed) => feed.tables[0] === orders).resolved(database.tick());
  writeItem(database, orders, 2, 'later');
  await capture.waitFor(3);
  assert.equal(capture.records.at(-1).sourceOffset.snapshot_completed, 'false');
  database.resolve();
  writeItem(database, orders, 3, 'last');
  await capture.waitFor(4);
  assert.equal(capture.records.at(-1).sourceOffset.snapshot_completed, 'true');
});

test('CockroachDB Kafka group offsets do not pass records that are not delivered', async (t) => {
  const { kafka, database } = await startKafka();
  const items = database.table('items', ITEM_COLUMNS);
  writeItem(database, items, 1, 'one');
  writeItem(database, items, 2, 'two');
  const options = { ...KAFKA_OPTIONS, kafkaConsumerOffsetCommitEnabled: true };
  const crashed = await new Capture(database, options).start(() => new Promise((resolve) => setTimeout(resolve, 100, 'crash')));
  await crashed.loop;
  const second = await crashed.restart();
  t.after(() => second.stop());
  await second.waitFor(2);
  assert.deepEqual(second.events(), ['r 1 one', 'r 2 two']);
  await until(() => kafka.groupOffsets.get('server.app.public.items:0') === 2, 'the group offsets were not committed');
});

test('CockroachDB Kafka repeats a delete whose tombstone was not delivered', async (t) => {
  const { database } = await startKafka();
  const items = database.table('items', ITEM_COLUMNS);
  writeItem(database, items, 1, 'one');
  const first = await new Capture(database, KAFKA_OPTIONS).start();
  await first.waitFor(1);
  writeItem(database, items, 1, null);
  await first.waitFor(3);
  const [, deletion, tombstone] = first.records;
  await first.stop();
  assert.equal(tombstone.sourceOffset['consumer.offset.server.app.public.items:0'], 1n);
  await first.store.commitBatch([{ partition: deletion.sourcePartition, offset: deletion.sourceOffset }]);
  const second = await first.restart();
  t.after(() => second.stop());
  await second.waitFor(2);
  assert.deepEqual(second.events(), ['d 1', 'tombstone 1']);
});

test('CockroachDB Kafka reuses only changefeeds that cover its tables and its topic prefix', async (t) => {
  const { database } = await startKafka();
  const items = database.table('items', ITEM_COLUMNS);
  const orders = database.table('orders', ITEM_COLUMNS);
  writeItem(database, items, 1, 'item');
  writeItem(database, orders, 1, 'order');
  const other = await new Capture(database, { ...KAFKA_OPTIONS, topicPrefix: 'server.x', tableIncludeList: ['app.public.orders'] }).start();
  await other.waitFor(1);
  await other.stop();
  const first = await new Capture(database, { ...KAFKA_OPTIONS, tableIncludeList: ['app.public.items'] }).start();
  await first.waitFor(1);
  await first.stop();
  const both = await new Capture(database, KAFKA_OPTIONS).start();
  t.after(() => both.stop());
  await both.waitFor(2);
  assert.deepEqual(both.events().sort(), ['r 1 item', 'r 1 order']);
  assert.deepEqual(database.statements.map(({ sql }) => /FOR TABLE (.*) INTO/.exec(sql)[1]), [
    '"app"."public"."orders"', '"app"."public"."items"', '"app"."public"."orders"',
  ]);

  database.jobsVisible = false;
  const blind = await new Capture(database, KAFKA_OPTIONS).start();
  await blind.loop;
  assert.match(blind.failure.message, /changefeed jobs could not be listed/);
  assert.equal(database.statements.length, 3);
});

test('CockroachDB Kafka reports a changefeed job that failed and starts over when the mode allows it', async (t) => {
  const { database } = await startKafka();
  const items = database.table('items', ITEM_COLUMNS);
  writeItem(database, items, 1, 'one');
  const first = await new Capture(database, KAFKA_OPTIONS).start();
  await first.waitFor(1);
  database.resolve();
  writeItem(database, items, 2, 'two');
  await first.waitFor(2);
  await first.stop();
  database.cancel(database.jobs[0]);
  database.expiredBefore = database.tick();
  const refused = await first.restart();
  await until(() => refused.failure !== null, 'the failed job was not noticed');
  assert.match(refused.failure.message, /has status 'failed': batch timestamp .* must be after replica GC threshold/);
  const recovered = await refused.restart({ ...first.options, snapshotMode: 'when_needed' });
  t.after(() => recovered.stop());
  await recovered.waitFor(2);
  assert.deepEqual(recovered.events(), ['r 1 one', 'r 2 two']);
});

test('CockroachDB Kafka starts over with a scan when old resolved timestamps arrive during the recovery', async (t) => {
  const { kafka, database } = await startKafka();
  const items = database.table('items', ITEM_COLUMNS);
  writeItem(database, items, 1, 'one');
  const options = { ...KAFKA_OPTIONS, snapshotMode: 'when_needed' };
  const first = await new Capture(database, options).start();
  await first.waitFor(1);
  const old = database.resolve();
  writeItem(database, items, 2, 'two');
  await first.waitFor(2);
  await first.stop();
  database.cancel(database.jobs[0]);
  writeItem(database, items, 3, 'lost by the old changefeed');
  database.expiredBefore = database.tick();
  // The topic still holds messages of the old changefeed, which are read while the new one is prepared.
  const execute = database.execute.bind(database);
  let recoveries = 0;
  database.execute = (socket, sql, values, simple) => {
    if (!sql.includes('cluster_logical_timestamp()') || database.jobs.length < 2) {
      execute(socket, sql, values, simple);
      return;
    }
    recoveries += 1;
    kafka.append('server.app.public.items', null, JSON.stringify({ resolved: old }));
    setTimeout(execute, 100, socket, sql, values, simple);
  };
  const recovered = await first.restart();
  t.after(() => recovered.stop());
  await until(() => database.statements.length === 3, 'the changefeed was not created again', 5_000);
  assert.equal(recoveries > 0, true);
  assert.equal(database.statements[2].options.get('initial_scan'), 'yes');
  await recovered.waitFor(3);
  assert.deepEqual(recovered.events(), ['r 1 one', 'r 2 two', 'r 3 lost by the old changefeed']);
});

test('CockroachDB Kafka marks the rows of every scan as reads when several changefeeds start over', async (t) => {
  const { database } = await startKafka();
  const tables = [database.table('items', ITEM_COLUMNS), database.table('orders', ITEM_COLUMNS)];
  for (const table of tables) writeItem(database, table, 1, 'old');
  const options = { ...KAFKA_OPTIONS, maxTablesPerChangefeed: 1, snapshotMode: 'when_needed' };
  const first = await new Capture(database, options).start();
  await first.waitFor(2);
  database.resolve();
  for (const table of tables) writeItem(database, table, 2, 'old');
  await first.waitFor(4);
  await first.stop();
  database.resolve();
  for (const job of [...database.jobs]) database.cancel(job);
  for (const table of tables) for (let id = 3; id <= 50; id++) writeItem(database, table, id, 'new');
  database.expiredBefore = database.tick();
  const recovered = await first.restart();
  t.after(() => recovered.stop());
  await recovered.waitFor(100);
  assert.deepEqual([...new Set(recovered.records.map((record) => record.value.get('op')))], ['r']);
});

test('CockroachDB Kafka reopens the connection that it reads table definitions with', async (t) => {
  const { database } = await startKafka();
  const items = database.table('items', ITEM_COLUMNS);
  writeItem(database, items, 1, 'one');
  const capture = await new Capture(database, KAFKA_OPTIONS).start();
  t.after(() => capture.stop());
  await capture.waitFor(1);
  database.disconnect();
  await until(() => database.sockets.size === 0);
  items.columns.push({ ...COLUMN_DEFAULTS, name: 'added' });
  database.write(items, { id: 2 }, { id: 2, name: 'two', added: 'new' });
  const records = await capture.waitFor(2);
  assert.equal(records[1].value.get('after').get('added'), 'new');
});

test('CockroachDB Kafka initial_only finishes after it read all rows', async () => {
  const { database } = await startKafka(2);
  const items = database.table('items', ITEM_COLUMNS);
  for (let id = 1; id <= 5; id++) writeItem(database, items, id, `item ${id}`);
  const options = { ...KAFKA_OPTIONS, snapshotMode: 'initial_only' };
  const first = await new Capture(database, options).start();
  await until(() => first.failure !== null || first.task.isFinished(), 'the snapshot did not finish');
  await first.loop;
  assert.equal(first.failure, null);
  assert.deepEqual(first.events().sort(), [1, 2, 3, 4, 5].map((id) => `r ${id} item ${id}`));
  const second = await first.restart();
  await second.loop;
  assert.deepEqual(second.events(), []);
  assert.equal(database.jobs.length, 1);
});

test('CockroachDB Kafka reports a message that it cannot read', async (t) => {
  const { kafka, database } = await startKafka();
  database.table('items', ITEM_COLUMNS);
  const capture = await new Capture(database, KAFKA_OPTIONS).start();
  t.after(() => capture.stop());
  await until(() => kafka.consumers === 1);
  kafka.append('server.app.public.items', '{"id":1}', 'no JSON');
  await until(() => capture.failure !== null, 'the message is repeated forever', 3_000);
  assert.match(capture.failure.message, /not valid JSON/);
});
