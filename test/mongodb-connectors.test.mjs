import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { promisify } from 'node:util';
import { MongoDbSinkConnector, MongoDbSourceConnector } from '../dist/mongodb/index.js';
import { RetriableConnectError, Schema, SinkRecord, Struct } from '../dist/index.js';
import { storedOffset } from '../scripts/fixtures/stored-offsets.mjs';

const { BSON } = createRequire(import.meta.url)('mongodb');
const { Binary, BSONRegExp, Code, DBRef, Decimal128, Double, EJSON, Int32, Long, ObjectId, Timestamp, deserialize, serialize } = BSON;
const LOSSLESS = { promoteValues: false, promoteLongs: false, bsonRegExp: true };
const OP_REPLY = 1;
const OP_QUERY = 2004;
const OP_MSG = 2013;

class CommandError extends Error {
  constructor(code, codeName, message, errorLabels = []) {
    super(message);
    this.reply = { ok: 0, errmsg: message, code, codeName, errorLabels };
  }
}

/** A replica set member with change streams that speaks the MongoDB wire protocol to the real driver. */
class FakeMongoServer {
  constructor() {
    this.collections = new Map();
    this.log = [];
    this.cursors = new Map();
    this.commands = [];
    this.failures = [];
    this.sockets = new Set();
    this.nextCursor = 1;
    this.sequence = 0;
    this.oldestSequence = 0;
  }

  async listen(t) {
    this.server = createServer((socket) => this.serve(socket));
    await this.open(0);
    this.port = this.server.address().port;
    t.after(() => this.close());
    return this;
  }

  open(port = this.port) {
    return new Promise((resolve) => this.server.listen(port, '127.0.0.1', resolve));
  }

  close() {
    for (const socket of this.sockets) socket.destroy();
    return new Promise((resolve) => this.server.close(resolve));
  }

  get uri() {
    return `mongodb://127.0.0.1:${this.port}/?directConnection=true&serverSelectionTimeoutMS=10000`;
  }

  /** The driver gives an operation up when no server is available for this long. */
  get impatientUri() {
    return this.uri.replace('10000', '500');
  }

  serve(socket) {
    this.sockets.add(socket);
    socket.on('close', () => this.sockets.delete(socket));
    socket.on('error', () => undefined);
    let buffered = Buffer.alloc(0);
    let work = Promise.resolve();
    socket.on('data', (chunk) => {
      buffered = Buffer.concat([buffered, chunk]);
      while (buffered.length >= 4 && buffered.length >= buffered.readInt32LE(0)) {
        const message = buffered.subarray(0, buffered.readInt32LE(0));
        buffered = buffered.subarray(message.length);
        work = work.then(() => this.answer(socket, message));
      }
    });
  }

  async answer(socket, message) {
    const requestId = message.readInt32LE(4);
    const opcode = message.readInt32LE(12);
    let command;
    if (opcode === OP_QUERY) {
      command = deserialize(message.subarray(message.indexOf(0, 20) + 9), LOSSLESS);
    } else {
      for (let offset = 20; offset < message.length;) {
        const kind = message[offset++];
        const size = message.readInt32LE(offset);
        if (kind === 0) command = { ...deserialize(message.subarray(offset, offset + size), LOSSLESS), ...command };
        else {
          const end = offset + size;
          let position = message.indexOf(0, offset + 4) + 1;
          const documents = [];
          while (position < end) {
            const length = message.readInt32LE(position);
            documents.push(deserialize(message.subarray(position, position + length), LOSSLESS));
            position += length;
          }
          command = { ...command, [message.toString('utf8', offset + 4, message.indexOf(0, offset + 4))]: documents };
        }
        offset += size;
      }
    }
    let reply;
    try {
      const failure = this.failures.find((candidate) => candidate.times > 0 && candidate.matches(command));
      if (failure !== undefined) {
        failure.times--;
        if (failure.error === 'disconnect') return socket.destroy();
        if (failure.error === 'outage') return void this.close().then(() => delay(1_500)).then(() => this.open());
        throw failure.error;
      }
      reply = { ok: 1, ...await this.run(command) };
    } catch (error) {
      if (!(error instanceof CommandError)) reply = { ok: 0, code: 8, errmsg: error.stack };
      else reply = error.reply;
    }
    // Stands in for bytes that are not UTF-8, which a BSON string can hold when a client wrote them.
    const body = Buffer.from(Buffer.from(serialize({ ...reply, operationTime: this.now() })).toString('latin1')
      .replaceAll('\u00c3\u00bf', '\u00ff\u00fe'), 'latin1');
    const header = Buffer.alloc(opcode === OP_QUERY ? 36 : 21);
    header.writeInt32LE(header.length + body.length, 0);
    header.writeInt32LE(requestId, 8);
    header.writeInt32LE(opcode === OP_QUERY ? OP_REPLY : OP_MSG, 12);
    if (opcode === OP_QUERY) header.writeInt32LE(1, 32);
    if (!socket.destroyed) socket.write(Buffer.concat([header, body]));
  }

  now() {
    return new Timestamp({ t: 1_767_225_600, i: this.sequence + 1 });
  }

  run(command) {
    const [name] = Object.keys(command);
    this.commands.push(command);
    const database = command.$db;
    const namespace = `${database}.${command[name]}`;
    switch (name.toLowerCase()) {
      case 'hello':
      case 'ismaster':
        return { helloOk: true, isWritablePrimary: true, ismaster: true, setName: 'rs0', hosts: [`127.0.0.1:${this.port}`],
          me: `127.0.0.1:${this.port}`, maxWireVersion: 21, minWireVersion: 0, maxBsonObjectSize: 16777216,
          maxMessageSizeBytes: 48000000, maxWriteBatchSize: 100000, logicalSessionTimeoutMinutes: 30 };
      case 'endsessions':
      case 'ping':
        return {};
      case 'killcursors':
        for (const id of command.cursors) this.cursors.delete(String(id));
        return {};
      case 'listdatabases':
        return { databases: [...new Set([...this.collections.keys()].map((key) => key.split('.')[0]))].map((value) => ({ name: value })) };
      case 'listcollections':
        return this.batch(`${database}.$cmd.listCollections`, [...this.collections.keys()].filter((key) => key.startsWith(`${database}.`))
          .map((key) => ({ name: key.slice(database.length + 1), type: 'collection' })));
      case 'count':
        return { n: new Int32((this.collections.get(namespace) ?? []).length) };
      case 'find': {
        let found = (this.collections.get(namespace) ?? []).filter((document) => matches(document, command.filter ?? {}));
        const direction = Number(command.sort?._id ?? 0);
        if (direction !== 0) found = found.toSorted((left, right) => direction * compare(left._id, right._id));
        return this.batch(namespace, command.limit === undefined ? found : found.slice(0, Number(command.limit)));
      }
      case 'insert':
        for (const document of command.documents) this.insert(namespace, document);
        return { n: new Int32(command.documents.length) };
      case 'delete':
        for (const { q } of command.deletes) this.delete(namespace, q);
        return { n: new Int32(command.deletes.length) };
      case 'update':
        for (const { q, u } of command.updates) this.replace(namespace, q, u);
        return { n: new Int32(command.updates.length), nModified: new Int32(0) };
      case 'aggregate':
        return this.aggregate(command, database);
      case 'getmore':
        return this.getMore(command);
      default:
        throw new CommandError(59, 'CommandNotFound', `no such command: '${name}'`);
    }
  }

  batch(ns, firstBatch) {
    return { cursor: { id: Long.ZERO, ns, firstBatch } };
  }

  aggregate(command, database) {
    const [{ $changeStream: options }, ...pipeline] = command.pipeline;
    if (options === undefined) {
      const count = (this.collections.get(`${database}.${command.aggregate}`) ?? []).filter((document) => matches(document, pipeline[0].$match)).length;
      return this.batch(`${database}.${command.aggregate}`, [{ n: new Int32(count) }]);
    }
    const token = options.startAfter ?? options.resumeAfter;
    let position = this.sequence;
    if (token !== undefined) {
      position = Number.parseInt(token._data, 16);
      if (options.resumeAfter !== undefined && token._data.endsWith('ff')) {
        throw new CommandError(260, 'InvalidResumeToken', 'Attempting to resume a change stream using \'resumeAfter\' is not allowed from an invalidate notification.');
      }
      position = Math.floor(position / 0x100);
      if (position < this.oldestSequence) throw this.lostHistory ?? new CommandError(286, 'ChangeStreamHistoryLost', 'Resume of change stream was not possible, as the resume point may no longer be in the oplog.', ['NonResumableChangeStreamError']);
    } else if (options.startAtOperationTime !== undefined) position = options.startAtOperationTime.i - 1;
    const id = Long.fromNumber(this.nextCursor++);
    const scope = options.allChangesForCluster === true ? '' : typeof command.aggregate === 'string' ? `${database}.${command.aggregate}` : database;
    const invalidated = token?._data.endsWith('ff') === true;
    const ns = `${database}.${typeof command.aggregate === 'string' ? command.aggregate : '$cmd.aggregate'}`;
    const cursor = { id, ns, scope, pipeline, position, fragment: Number.parseInt(token?._data.slice(-2) ?? '00', 16) % 0xff, skipInvalidate: invalidated };
    this.cursors.set(String(id), cursor);
    return { cursor: { id, ns, firstBatch: [], postBatchResumeToken: tokenOf(position, invalidated ? 0xff : cursor.fragment) } };
  }

  async getMore(command) {
    const cursor = this.cursors.get(String(command.getMore));
    const deadline = Date.now() + Number(command.maxTimeMS ?? 20);
    while (cursor !== undefined && this.cursors.has(String(cursor.id))) {
      const event = this.log.find((candidate) => candidate.sequence > cursor.position);
      if (event === undefined) {
        if (Date.now() < deadline) {
          await delay(2);
          continue;
        }
        return { cursor: { id: cursor.id, ns: cursor.ns, nextBatch: [], postBatchResumeToken: tokenOf(cursor.position, cursor.skipInvalidate ? 0xff : 0) } };
      }
      const invalidates = event.operationType === 'dropDatabase' ? cursor.scope.split('.')[0] === event.ns.db
        : ['drop', 'rename'].includes(event.operationType) && cursor.scope === `${event.ns.db}.${event.ns.coll}`;
      if (invalidates) {
        this.cursors.delete(String(cursor.id));
        const invalidate = { _id: tokenOf(event.sequence, 0xff), operationType: 'invalidate', clusterTime: event.clusterTime };
        return { cursor: { id: Long.ZERO, ns: cursor.ns, nextBatch: this.filter(cursor, [invalidate]), postBatchResumeToken: invalidate._id } };
      }
      const { sequence, ...document } = event;
      const namespace = `${event.ns.db}.${event.ns.coll}`;
      const inScope = cursor.scope === '' || namespace === cursor.scope || event.ns.db === cursor.scope;
      const visible = inScope ? this.filter(cursor, [document]) : [];
      cursor.skipInvalidate = false;
      const fragments = visible.length > 0 ? event.fragments : undefined;
      if (fragments !== undefined) {
        const fragment = fragments[cursor.fragment];
        cursor.fragment = (cursor.fragment + 1) % fragments.length;
        const token = tokenOf(cursor.fragment === 0 ? sequence : sequence - 1, cursor.fragment);
        if (cursor.fragment === 0) cursor.position = sequence;
        return { cursor: { id: cursor.id, ns: cursor.ns, nextBatch: [{ _id: token, ...fragment }], postBatchResumeToken: token } };
      }
      cursor.position = sequence;
      return { cursor: { id: cursor.id, ns: cursor.ns, nextBatch: visible, postBatchResumeToken: tokenOf(sequence, 0) } };
    }
    throw new CommandError(43, 'CursorNotFound', 'cursor id not found', ['ResumableChangeStreamError']);
  }

  filter(cursor, events) {
    return events.filter((event) => cursor.pipeline.every((stage) => stage.$match === undefined || matches(event, stage.$match)));
  }

  event(operationType, namespace, fields = {}) {
    const separator = namespace.indexOf('.');
    const sequence = ++this.sequence;
    const clusterTime = new Timestamp({ t: 1_767_225_600, i: sequence });
    this.log.push({ sequence, _id: tokenOf(sequence, 0), operationType, clusterTime, wallTime: new Date(1_767_225_600_000),
      ns: { db: namespace.slice(0, separator), coll: namespace.slice(separator + 1) }, ...fields });
  }

  insert(namespace, document) {
    if (!this.collections.has(namespace)) this.collections.set(namespace, []);
    this.collections.get(namespace).push(document);
    this.event('insert', namespace, { documentKey: { _id: document._id }, fullDocument: document });
  }

  delete(namespace, filter) {
    const documents = this.collections.get(namespace) ?? [];
    const index = documents.findIndex((document) => matches(document, filter));
    if (index < 0) return;
    const [{ _id }] = documents.splice(index, 1);
    this.event('delete', namespace, { documentKey: { _id } });
  }

  replace(namespace, filter, document) {
    const documents = this.collections.get(namespace) ?? [];
    const index = documents.findIndex((candidate) => matches(candidate, filter));
    if (index < 0) return this.insert(namespace, document);
    documents[index] = document;
    this.event('replace', namespace, { documentKey: { _id: document._id }, fullDocument: document });
  }

  drop(namespace) {
    this.collections.delete(namespace);
    this.event('drop', namespace);
  }

  loseHistory(error) {
    this.lostHistory = error;
    this.oldestSequence = this.sequence;
    this.log.length = 0;
  }

  streams() {
    return this.commands.filter((command) => command.pipeline?.[0].$changeStream !== undefined);
  }
}

/** The last byte is a split-event fragment, or 0xff for an invalidate event. */
function tokenOf(sequence, last) {
  return { _data: (sequence * 0x100 + last).toString(16).padStart(12, '0') };
}

function typeRank(value) {
  if (value === null || value === undefined) return 1;
  if (typeof value === 'number' || value instanceof Int32 || value instanceof Double || value instanceof Long) return 2;
  if (typeof value === 'string') return 3;
  if (value instanceof ObjectId) return 7;
  if (value instanceof Binary) return 6;
  if (value instanceof Date) return 9;
  return 4;
}

function compare(left, right) {
  const difference = typeRank(left) - typeRank(right);
  if (difference !== 0) return difference;
  const [first, second] = typeRank(left) === 2 ? [Number(left), Number(right)]
    : typeof left === 'string' ? [left, right] : [EJSON.stringify(left), EJSON.stringify(right)];
  return first < second ? -1 : first > second ? 1 : 0;
}

function matches(document, filter) {
  return Object.entries(filter).every(([name, condition]) => {
    if (name === '$and') return condition.every((member) => matches(document, member));
    if (name === '$or') return condition.some((member) => matches(document, member));
    if (name === '$expr') {
      const [[operator, [path, { $literal: literal }]]] = Object.entries(condition);
      const order = compare(document[path.slice(1)], literal);
      return operator === '$gt' ? order > 0 : order <= 0;
    }
    if (name.startsWith('$')) throw new CommandError(2, 'BadValue', `unknown top level operator: ${name}`);
    const value = name.split('.').reduce((member, part) => member?.[part], document);
    const operators = Object.entries(condition ?? {}).filter(([key]) => key.startsWith('$'));
    if (typeof condition !== 'object' || condition?._bsontype !== undefined || operators.length === 0) return compare(value, condition) === 0;
    return operators.every(([operator, operand]) => {
      if (operator === '$in') return operand.some((member) => compare(value, member) === 0);
      // Outside $expr, a comparison only matches values of the type of its operand.
      const order = typeRank(value) === typeRank(operand) ? compare(value, operand) : Number.NaN;
      if (operator === '$gt') return order > 0;
      if (operator === '$lte') return order <= 0;
      throw new CommandError(2, 'BadValue', `unknown operator: ${operator}`);
    });
  });
}

/** Runs the task as the source worker does: a batch is committed, and its offset stored, before the next poll. */
class SourceRun {
  constructor(t, server, options, offsets) {
    this.offsets = offsets;
    this.records = [];
    this.errors = [];
    this.abort = new AbortController();
    this.connector = new MongoDbSourceConnector({
      connectionString: server.uri, topicPrefix: 'rs', maxAwaitTimeMs: 20, reconnect: { initialDelayMs: 1, maxDelayMs: 5 }, ...options,
    });
    this.task = this.connector.taskFactory().create();
    t.after(() => this.stop());
  }

  async start() {
    await this.connector.start({}, {});
    await this.task.start({}, {
      config: {},
      signal: this.abort.signal,
      offsets: { getOffset: async () => storedOffset(this.offsets.value) },
      requestTaskReconfiguration() {},
      raiseError: (error) => this.errors.push(error),
    });
    this.polling = this.poll().catch((error) => {
      if (!this.stopped) this.errors.push(error);
    });
    return this;
  }

  async poll() {
    while (!this.stopped) {
      const batch = await this.task.poll();
      if (batch === null) return;
      this.records.push(...batch);
      if (batch.length > 0) this.offsets.value = batch.at(-1).sourceOffset;
    }
  }

  async until(count, message = `${count} records`) {
    const reached = typeof count === 'function' ? count : (records) => records.length >= count;
    const deadline = Date.now() + 10_000;
    while (!reached(this.records)) {
      if (this.errors.length > 0) throw this.errors[0];
      if (Date.now() > deadline) assert.fail(`Timed out waiting for ${message}; got ${JSON.stringify(this.records.map(summary))}`);
      await delay(5);
    }
    return this.records;
  }

  async stop() {
    if (this.stopped) return;
    this.stopped = true;
    this.abort.abort(new Error('test finished'));
    await this.task.stop();
    await this.polling;
  }
}

const startServer = (t) => new FakeMongoServer().listen(t);
const start = (t, server, options = {}, offsets = { value: null }) => new SourceRun(t, server, options, offsets).start();
const summary = (record) => record.value === null ? 'tombstone' : `${record.value.get('op')}:${record.key.get('id')}`;
const summaries = (records) => records.map(summary);
const after = (record) => record.value.get('after');
const item = (id, fields = {}) => ({ _id: new Int32(id), ...fields });

test('MongoDB source snapshots, streams and resumes from the stored token', async (t) => {
  const server = await startServer(t);
  server.insert('shop.items', item(1, { name: 'one' }));
  server.insert('shop.items', item(2, { name: 'two' }));
  const offsets = { value: null };
  const first = await start(t, server, {}, offsets);
  await first.until(2);
  server.insert('shop.items', item(3));
  server.delete('shop.items', item(1));
  await first.until(5);
  assert.deepEqual(summaries(first.records), ['r:1', 'r:2', 'c:3', 'd:1', 'tombstone']);
  await first.stop();
  server.insert('shop.items', item(4));
  const second = await start(t, server, {}, offsets);
  assert.deepEqual(summaries(await second.until(1)), ['c:4']);
});

const typedFields = {
  int: new Int32(5), long: Long.fromNumber(5), big: Long.fromString('9007199254740993'), whole: new Double(5), half: new Double(5.5),
  nan: new Double(Number.NaN), date: new Date(1_000), decimal: Decimal128.fromString('1.10'), binary: new Binary(Buffer.from('ab'), 0),
  pattern: new BSONRegExp('(?i)shop', 'x'), list: [new Double(1), Long.fromNumber(2)],
};

test('MongoDB documents keep their BSON types in every JSON mode', async (t) => {
  const server = await startServer(t);
  server.insert('shop.items', item(1, typedFields));
  const read = async (jsonSerializationMode) => {
    const run = await start(t, server, jsonSerializationMode === undefined ? {} : { jsonSerializationMode });
    const [record] = await run.until(1);
    await run.stop();
    return after(record);
  };
  // Formats of Debezium 3.8.0 for Java, except that relaxed JSON keeps large integers apart from numbers.
  const strict = '{"_id": 1,"int": 5,"long": {"$numberLong": "5"},"big": {"$numberLong": "9007199254740993"},"whole": 5.0,"half": 5.5,' +
    '"nan": {"$numberDouble": "NaN"},"date": {"$date": 1000},"decimal": {"$numberDecimal": "1.10"},' +
    '"binary": {"$binary": "YWI=","$type": "00"},"pattern": {"$regex": "(?i)shop","$options": "x"},"list": [1.0,{"$numberLong": "2"}]}';
  assert.equal(await read(undefined), strict);
  assert.equal(await read('strict'), strict);
  const canonical = await read('extended');
  assert.deepEqual(JSON.parse(canonical), JSON.parse(EJSON.stringify(item(1, typedFields), { relaxed: false })));
  assert.match(canonical, /^\{"_id": \{"\$numberInt": "1"\},"int": /);
  assert.equal(await read('relaxed'), '{"_id": 1,"int": 5,"long": 5,"big": {"$numberLong": "9007199254740993"},"whole": 5.0,"half": 5.5,' +
    '"nan": {"$numberDouble": "NaN"},"date": {"$date": "1970-01-01T00:00:01Z"},"decimal": {"$numberDecimal": "1.10"},' +
    '"binary": {"$binary": {"base64": "YWI=","subType": "00"}},"pattern": {"$regularExpression": {"pattern": "(?i)shop","options": "x"}},"list": [1.0,2]}');
});

test('MongoDB documents have the same text as with the Java driver', async (t) => {
  const server = await startServer(t);
  server.insert('shop.items', {
    _id: 1, text: 'é e\u0301 😀 \u2028 €\t"', doubles: [1e7, 1.5e-300, 5e-324, 1e23, 0.001, 9_999_999.5].map((value) => new Double(value)),
    timestamp: new Timestamp({ t: 5, i: 7 }), code: new Code('f', { n: Long.fromNumber(5), at: new Date(1_500), d: new Double(1) }),
    ref: new DBRef('coll', new ObjectId('00112233445566778899aabb'), 'db', { extra: Long.fromNumber(5), at: new Date(1_500) }),
  });
  // Written by org.mongodb:bson 5.6.5.
  const plain = '"doubles": [1.0E7,1.5E-300,4.9E-324,1.0E23,0.001,9999999.5],"timestamp": {"$timestamp": {"t": 5,"i": 7}},';
  const text = String.raw`"text": "é e\u0301 \ud83d\ude00 \u2028 €\t\"",`;
  const id = '"$id": {"$oid": "00112233445566778899aabb"}';
  const expected = {
    strict: `{"_id": 1,${text}${plain}"code": {"$code": "f","$scope": {"n": {"$numberLong": "5"},"at": {"$date": 1500},"d": 1.0}},` +
      `"ref": {"$ref": "coll",${id},"$db": "db","extra": {"$numberLong": "5"},"at": {"$date": 1500}}}`,
    relaxed: `{"_id": 1,${text}${plain}"code": {"$code": "f","$scope": {"n": 5,"at": {"$date": "1970-01-01T00:00:01.5Z"},"d": 1.0}},` +
      `"ref": {"$ref": "coll",${id},"$db": "db","extra": 5,"at": {"$date": "1970-01-01T00:00:01.5Z"}}}`,
    extended: `{"_id": {"$numberInt": "1"},${text}"doubles": [{"$numberDouble": "1.0E7"},{"$numberDouble": "1.5E-300"},` +
      '{"$numberDouble": "4.9E-324"},{"$numberDouble": "1.0E23"},{"$numberDouble": "0.001"},{"$numberDouble": "9999999.5"}],' +
      '"timestamp": {"$timestamp": {"t": 5,"i": 7}},"code": {"$code": "f","$scope": {"n": {"$numberLong": "5"},' +
      '"at": {"$date": {"$numberLong": "1500"}},"d": {"$numberDouble": "1.0"}}},' +
      `"ref": {"$ref": "coll",${id},"$db": "db","extra": {"$numberLong": "5"},"at": {"$date": {"$numberLong": "1500"}}}}`,
  };
  for (const [jsonSerializationMode, document] of Object.entries(expected)) {
    const run = await start(t, server, { jsonSerializationMode });
    const [record] = await run.until(1);
    await run.stop();
    assert.equal(after(record), document);
  }
});

test('MongoDB keys have one format in every JSON mode, for snapshots and changes', async (t) => {
  const ids = [new Int32(7), Long.fromNumber(8), 'nine', new ObjectId('00112233445566778899aabb'), Long.fromString('1234567890123456789'),
    { a: new Int32(1), b: 'y' }, new Date(1_500), new Date(-1), new Double(12_345_678.5), new Double(1e10), new Double(0.0001), new Double(100)];
  const expected = ['7', '8', '"nine"', '{"$oid": "00112233445566778899aabb"}', '1234567890123456789', '{"a": 1,"b": "y"}',
    '{"$date": "1970-01-01T00:00:01.5Z"}', '{"$date": {"$numberLong": "-1"}}', '1.23456785E7', '1.0E10', '1.0E-4', '100.0'];
  for (const jsonSerializationMode of ['legacy', 'extended']) {
    const server = await startServer(t);
    for (const _id of ids) server.insert('shop.items', { _id });
    const run = await start(t, server, { jsonSerializationMode });
    await run.until(ids.length);
    for (const _id of ids) server.delete('shop.items', { _id });
    await run.until(ids.length * 3);
    assert.deepEqual(run.records.slice(0, ids.length).map((record) => record.key.get('id')).sort(), [...expected].sort());
    assert.deepEqual(run.records.slice(ids.length).filter((record) => record.value !== null).map((record) => record.key.get('id')), expected);
  }
});

test('MongoDB strings with invalid UTF-8 are replaced as the Java driver does', async (t) => {
  const server = await startServer(t);
  server.insert('shop.items', item(1, { name: 'a\u00ff' }));
  const run = await start(t, server);
  await run.until(1);
  server.insert('shop.items', item(2, { name: 'b\u00ff' }));
  await run.until(2);
  assert.deepEqual(run.records.map((record) => JSON.parse(after(record)).name), ['a\ufffd\ufffd', 'b\ufffd\ufffd']);
});

test('MongoDB update descriptions keep values, removals and truncations', async (t) => {
  const server = await startServer(t);
  const run = await start(t, server, { fieldExcludeList: 'shop.items.address.zip', fieldRenames: 'shop.items.info:details' });
  server.event('update', 'shop.items', {
    documentKey: { _id: new Int32(1) },
    updateDescription: {
      updatedFields: { total: Long.fromString('9007199254740993'), 'info.a': new Double(2), at: new Date(1_000) },
      removedFields: ['address', 'address.zip', 'address.zip.code', 'info.b'],
      truncatedArrays: [{ field: 'info.tags', newSize: new Int32(2) }, { field: 'tags', newSize: new Int32(0) }],
    },
    fullDocument: null,
  });
  const [record] = await run.until(1);
  assert.equal(after(record), null);
  const description = record.value.get('updateDescription');
  assert.equal(description.get('updatedFields'),
    '{"total": {"$numberLong": "9007199254740993"}, "at": {"$date": "1970-01-01T00:00:01Z"}, "details.a": 2.0}');
  assert.deepEqual(description.get('removedFields'), ['address', 'details.b']);
  assert.deepEqual(description.get('truncatedArrays').map((entry) => [entry.get('field'), entry.get('size')]), [['details.tags', 2], ['tags', 0]]);
});

test('MongoDB transaction events carry their session and transaction number', async (t) => {
  const server = await startServer(t);
  const run = await start(t, server);
  server.event('insert', 'shop.items', { documentKey: { _id: new Int32(1) }, fullDocument: item(1),
    lsid: { id: new Binary(Buffer.alloc(16, 1), 4) }, txnNumber: Long.fromNumber(3) });
  const [record] = await run.until(1);
  assert.equal(record.value.get('source').get('txnNumber'), 3n);
  assert.equal(record.sourceOffset.txnNumber, 3n);
});

for (const [name, cursorPipeline] of [['', []], [' that a user pipeline hides', [{ $match: { operationType: 'insert' } }]]]) {
  test(`MongoDB capture of one collection survives a drop, a rename and an invalidate event${name}`, async (t) => {
    const server = await startServer(t);
    const offsets = { value: null };
    const run = await start(t, server, { snapshotMode: 'no_data', captureScope: 'collection', captureTarget: 'shop.items', cursorPipeline }, offsets);
    server.insert('shop.items', item(1));
    await run.until(1);
    server.drop('shop.items');
    server.insert('shop.items', item(2));
    server.event('rename', 'shop.items');
    server.insert('shop.items', item(3));
    await run.until(3);
    assert.deepEqual(summaries(run.records), ['c:1', 'c:2', 'c:3']);
    await run.stop();
    server.event('dropDatabase', 'shop.');
    server.insert('shop.items', item(4));
    const second = await start(t, server, { captureScope: 'collection', captureTarget: 'shop.items', cursorPipeline }, offsets);
    assert.deepEqual(summaries(await second.until(1)), ['c:4']);
  });
}

test('MongoDB collection names may contain dots in captureTarget', async (t) => {
  const server = await startServer(t);
  server.insert('shop.fs.files', item(1));
  server.insert('shop.fs', item(2));
  const run = await start(t, server, { captureScope: 'collection', captureTarget: 'shop.fs.files' });
  await run.until(1);
  server.insert('shop.fs', item(3));
  server.insert('shop.fs.files', item(4));
  await run.until(2);
  assert.deepEqual(summaries(run.records), ['r:1', 'c:4']);
  assert.throws(() => new MongoDbSourceConnector({
    connectionString: server.uri, topicPrefix: 'rs', captureScope: 'collection', captureTarget: '.files' }), /captureTarget/);
});

test('MongoDB streaming continues after an outage without a gap or repetition', async (t) => {
  const warnings = [];
  const onWarning = (warning) => warnings.push(warning.message);
  process.on('warning', onWarning);
  t.after(() => process.off('warning', onWarning));
  const server = await startServer(t);
  const run = await start(t, server, { snapshotMode: 'no_data', connectionString: server.impatientUri });
  server.insert('shop.items', item(1));
  await run.until(1);
  await server.close();
  server.insert('shop.items', item(2));
  // Longer than the server selection timeout, after which the driver gives the change stream up.
  await delay(1_500);
  assert.deepEqual(run.errors, []);
  await server.open();
  server.insert('shop.items', item(3));
  await run.until(3);
  assert.deepEqual(summaries(run.records), ['c:1', 'c:2', 'c:3']);
  assert.ok(warnings.some((message) => /MongoDB change stream stopped with a transient error/.test(message)));

  server.failures.push({ matches: (command) => command.getMore !== undefined, times: 1, error: new CommandError(13, 'Unauthorized', 'not authorized on shop') });
  await assert.rejects(run.until(4), /not authorized/);
});

test('MongoDB split events are joined when the connection breaks between their fragments', async (t) => {
  const server = await startServer(t);
  const run = await start(t, server, { snapshotMode: 'no_data', cursorOversizeHandlingMode: 'split' });
  let position = 0;
  server.failures.push({ matches: (command) => command.getMore !== undefined && [...server.cursors.values()].some((cursor) => cursor.fragment === 1) && ++position > 0,
    times: 1, error: 'disconnect' });
  server.event('update', 'shop.items', { documentKey: { _id: new Int32(1) }, fragments: [
    { splitEvent: { fragment: new Int32(1), of: new Int32(2) }, operationType: 'update', ns: { db: 'shop', coll: 'items' },
      documentKey: { _id: new Int32(1) }, clusterTime: server.now() },
    { splitEvent: { fragment: new Int32(2), of: new Int32(2) }, fullDocument: item(1, { name: 'large' }) },
  ] });
  server.insert('shop.items', item(2));
  await run.until(2);
  assert.equal(position, 1);
  assert.deepEqual(run.records.map((record) => after(record)), ['{"_id": 1,"name": "large"}', '{"_id": 2}']);
});

test('MongoDB when_needed repeats the snapshot when the server no longer finds the resume token', async (t) => {
  for (const error of [
    new CommandError(286, 'ChangeStreamHistoryLost', 'the resume point may no longer be in the oplog', ['NonResumableChangeStreamError']),
    new CommandError(280, 'ChangeStreamFatalError', 'cannot resume stream; the resume token was not found', ['NonResumableChangeStreamError']),
  ]) {
    const server = await startServer(t);
    server.insert('shop.items', item(1));
    const offsets = { value: null };
    const first = await start(t, server, { snapshotMode: 'when_needed' }, offsets);
    await first.until(1);
    await first.stop();
    server.insert('shop.items', item(2));
    server.insert('shop.items', item(3));
    server.loseHistory(error);
    const second = await start(t, server, { snapshotMode: 'when_needed' }, offsets);
    assert.deepEqual(summaries(await second.until(3)), ['r:1', 'r:2', 'r:3']);
  }
});

const signalOptions = { signalDataCollection: 'dbz.signals', collectionIncludeList: undefined, incrementalSnapshotChunkSize: 2, snapshotMode: 'no_data' };
let nextSignal = 1;
const signal = (type, data) => ({ _id: new ObjectId(), id: `signal-${nextSignal++}`, type, data });
const snapshotOf = (collection, extra = {}) => signal('execute-snapshot', { type: 'INCREMENTAL', 'data-collections': [collection], ...extra });
const reads = (records) => summaries(records).filter((entry) => entry.startsWith('r:'));

for (const strategy of ['insert_insert', 'insert_delete']) {
  test(`MongoDB incremental snapshots read ids of every type with ${strategy} watermarks`, async (t) => {
    const server = await startServer(t);
    const ids = [new Int32(1), new Double(2.5), Long.fromNumber(3), 'a', 'b', '$c', new ObjectId('00112233445566778899aabb')];
    for (const _id of ids) server.insert('shop.items', { _id });
    const run = await start(t, server, { ...signalOptions, incrementalSnapshotWatermarkingStrategy: strategy, skippedOperations: ['c', 'd'] });
    server.insert('dbz.signals', snapshotOf('shop.items'));
    await run.until((records) => reads(records).length === ids.length, 'the incremental snapshot');
    assert.deepEqual(reads(run.records), ['r:1', 'r:2.5', 'r:3', 'r:"$c"', 'r:"a"', 'r:"b"', 'r:{"$oid": "00112233445566778899aabb"}']);
  });
}

test('MongoDB signals that cannot be executed are ignored', async (t) => {
  const server = await startServer(t);
  for (const id of [1, 2, 3]) server.insert('shop.items', item(id));
  const offsets = { value: null };
  const run = await start(t, server, signalOptions, offsets);
  server.insert('dbz.signals', signal('execute-snapshot', '{"type":"INCREMENTAL"'));
  server.insert('dbz.signals', snapshotOf('shop.[items'));
  server.insert('dbz.signals', snapshotOf('shop.unknown'));
  server.insert('dbz.signals', snapshotOf('shop.items', { 'additional-conditions': [{ 'data-collection': 'shop.items', filter: '{"$badoperator":1}' }] }));
  await delay(150);
  server.insert('dbz.signals', snapshotOf('shop.items'));
  server.insert('dbz.signals', signal('stop-snapshot', { type: 'INCREMENTAL', 'data-collections': ['shop.[items'] }));
  await run.until((records) => reads(records).length === 3, 'the last signal');
  assert.deepEqual(reads(run.records), ['r:1', 'r:2', 'r:3']);
});

test('MongoDB incremental snapshots repeat the chunk that an outage interrupted', async (t) => {
  const server = await startServer(t);
  for (const id of [1, 2, 3, 4, 5]) server.insert('shop.items', item(id));
  const run = await start(t, server, { ...signalOptions, connectionString: server.impatientUri });
  let inserts = 0;
  const outage = { matches: (command) => command.insert === 'signals' && ++inserts === 4, times: 1, error: 'outage' };
  server.failures.push(outage);
  server.insert('dbz.signals', snapshotOf('shop.items'));
  await run.until((records) => reads(records).length >= 5, 'the incremental snapshot');
  assert.equal(outage.times, 0);
  assert.deepEqual(reads(run.records), ['r:1', 'r:2', 'r:3', 'r:4', 'r:5']);
});

const TOPIC = 'db.shop.items';
const keySchema = Schema.struct([{ name: 'id', schema: Schema.INT32_SCHEMA }]);
const optional = (type, options = {}) => Schema.primitive(type, { optional: true, ...options });
const rowSchema = Schema.struct([{ name: 'id', schema: Schema.INT32_SCHEMA }, { name: 'name', schema: optional('string') }], { optional: true });
const envelopeSchema = (row) => Schema.struct([{ name: 'before', schema: row }, { name: 'after', schema: row },
  { name: 'source', schema: Schema.struct([{ name: 'table', schema: Schema.STRING_SCHEMA }]) }, { name: 'op', schema: Schema.STRING_SCHEMA }],
{ name: 'db.Envelope' });
const envelope = (op, before, value, row = rowSchema, table = 'items') => {
  const schema = envelopeSchema(row);
  const struct = (fields) => fields === null ? null : typeof fields === 'string' ? fields
    : Object.entries(fields).reduce((result, [name, member]) => result.put(name, member), new Struct(row));
  return { valueSchema: schema, value: new Struct(schema).put('before', struct(before)).put('after', struct(value))
    .put('source', new Struct(schema.field('source').schema).put('table', table)).put('op', op) };
};
let nextOffset = 0n;
const sinkRecord = (id, value, options = {}) => new SinkRecord({
  topic: TOPIC, kafkaPartition: 0, kafkaOffset: nextOffset++,
  keySchema: id === null ? null : keySchema, key: id === null ? null : new Struct(keySchema).put('id', id),
  valueSchema: null, value: null, ...value, ...options,
});
const upsert = (id, name) => sinkRecord(id, envelope('u', null, { id, name }));

async function startSink(t, server, config = {}) {
  const connector = new MongoDbSinkConnector();
  connector.start({ 'mongodb.connection.string': server.uri, 'sink.database': 'target', 'collection.name.format': 'items', ...config }, {});
  const task = connector.taskFactory().create();
  await task.start({}, {});
  t.after(async () => {
    await task.stop();
    connector.stop();
  });
  return task;
}
const written = (server, namespace = 'target.items') => server.collections.get(namespace) ?? [];

test('MongoDB sink ignores tombstones and deletes that its key mode or delete.enabled excludes', async (t) => {
  const server = await startServer(t);
  for (const [mode, enabled] of [['record_value', true], ['record_header', true], ['record_value', false], ['record_key', false], ['none', false]]) {
    const task = await startSink(t, server, { 'primary.key.mode': mode, 'primary.key.fields': 'id', 'delete.enabled': String(enabled), 'collection.name.format': mode + enabled });
    const headers = [{ key: 'id', schema: Schema.INT32_SCHEMA, value: 1 }];
    await task.put([
      sinkRecord(1, envelope('c', null, { id: 1, name: 'one' }), { headers }),
      sinkRecord(null, {}),
      ...(enabled ? [] : [sinkRecord(null, envelope('d', null, null))]),
    ]);
    await task.flush();
    assert.equal(written(server, `target.${mode}${enabled}`).length, 1, mode);
  }
  const deleting = await startSink(t, server, { 'delete.enabled': 'true' });
  await deleting.put([upsert(1, 'one'), upsert(2, 'two')]);
  await deleting.flush();
  await deleting.put([sinkRecord(1, envelope('d', { id: 1, name: 'one' }, null)), sinkRecord(2, {})]);
  await deleting.flush();
  assert.deepEqual(written(server), []);
});

test('MongoDB sink keeps the records of earlier calls when a later write fails', async (t) => {
  const server = await startServer(t);
  const task = await startSink(t, server, { 'batch.size': '3', 'mongodb.connection.string': server.impatientUri });
  await task.put([upsert(1, 'one'), upsert(2, 'two')]);
  server.failures.push({ matches: (command) => command.update !== undefined, times: 1, error: 'outage' });
  const later = [upsert(3, 'three'), upsert(4, 'four'), upsert(5, 'five'), upsert(6, 'six'), upsert(7, 'seven')];
  await assert.rejects(task.put(later), RetriableConnectError);
  for (let attempt = 0; ; attempt++) {
    try {
      await task.put(later);
      break;
    } catch (error) {
      if (!(error instanceof RetriableConnectError) || attempt === 50) throw error;
      await delay(100);
    }
  }
  await task.flush();
  assert.deepEqual(written(server).map((document) => document._id.id.value), [1, 2, 3, 4, 5, 6, 7]);
});

test('MongoDB sink keeps numeric types, large JSON integers and timestamps', async (t) => {
  const server = await startServer(t);
  const row = Schema.struct([
    { name: 'id', schema: Schema.INT32_SCHEMA },
    { name: 'ratio', schema: optional('float64') },
    { name: 'share', schema: optional('float32') },
    { name: 'json', schema: optional('string', { name: 'io.debezium.data.Json' }) },
    { name: 'at', schema: optional('int64', { name: 'org.apache.kafka.connect.data.Timestamp' }) },
    { name: 'price', schema: optional('bytes', { name: 'org.apache.kafka.connect.data.Decimal', parameters: { scale: '-2' } }) },
  ], { optional: true });
  const task = await startSink(t, server);
  await task.put([sinkRecord(1, envelope('c', null, {
    id: 1, ratio: 5, share: 2, json: '{"order":9007199254740993,"small":1}', at: 1_000n, price: Buffer.from([5]),
  }, row))]);
  await task.flush();
  const [document] = written(server);
  assert.ok(document.ratio instanceof Double);
  assert.ok(document.share instanceof Double);
  assert.equal(document.json.order.toString(), '9007199254740993');
  assert.equal(document.json.small.value, 1);
  assert.deepEqual(document.at, new Date(1_000));
  assert.equal(Number(document.price.toString()), 500);
});

test('MongoDB sink stores the documents of a MongoDB source with their types', async (t) => {
  const server = await startServer(t);
  const json = optional('string', { name: 'io.debezium.data.Json' });
  const source = { _id: new ObjectId('00112233445566778899aabb'), total: Long.fromNumber(5), at: new Date(1_000), data: new Binary(Buffer.from('ab'), 0) };
  for (const [index, options] of [{ legacy: true, relaxed: false }, { relaxed: false }].entries()) {
    const task = await startSink(t, server, { 'primary.key.mode': 'none', 'collection.name.format': `copy${index}` });
    await task.put([sinkRecord(null, envelope('c', null, EJSON.stringify(source, options), json))]);
    await task.flush();
    assert.equal(EJSON.stringify(written(server, `target.copy${index}`)[0], { relaxed: false }), EJSON.stringify(source, { relaxed: false }));
  }
});

test('MongoDB sink keeps the digits and types of plain numbers in a document', async (t) => {
  const server = await startServer(t);
  const task = await startSink(t, server, { 'primary.key.mode': 'none' });
  const document = '{"whole":1.0,"large":9007199254740993,"small":1,"list":[2.0,{"zero":-0.0}],"at":{"$date":1000}}';
  await task.put([sinkRecord(null, envelope('c', null, document, optional('string', { name: 'io.debezium.data.Json' })))]);
  await task.flush();
  const { _id: _, ...stored } = written(server)[0];
  assert.equal(EJSON.stringify(stored, { relaxed: false }), '{"whole":{"$numberDouble":"1.0"},"large":{"$numberLong":"9007199254740993"},' +
    '"small":{"$numberInt":"1"},"list":[{"$numberDouble":"2.0"},{"zero":{"$numberDouble":"-0.0"}}],"at":{"$date":{"$numberLong":"1000"}}}');
});

test('MongoDB sink keeps a field named __proto__', async (t) => {
  const server = await startServer(t);
  const task = await startSink(t, server, { 'primary.key.mode': 'none' });
  const document = '{"__proto__":{"a":{"__proto__":1}},"b":2}';
  await task.put([sinkRecord(null, envelope('c', null, document, optional('string', { name: 'io.debezium.data.Json' })))]);
  await task.flush();
  const { _id: _, ...stored } = written(server)[0];
  assert.equal(EJSON.stringify(stored), document);
});

test('MongoDB sink uses the documented Kafka coordinates and keeps value fields of similar names', async (t) => {
  const server = await startServer(t);
  const row = Schema.struct([{ name: 'topic', schema: Schema.STRING_SCHEMA }, { name: 'offset', schema: Schema.INT32_SCHEMA }], { optional: true });
  const task = await startSink(t, server, { 'primary.key.mode': 'kafka' });
  await task.put([sinkRecord(null, envelope('c', null, { topic: 'news', offset: 3 }, row), { kafkaOffset: 12n })]);
  await task.flush();
  const [document] = written(server);
  assert.deepEqual(JSON.parse(EJSON.stringify(document)), {
    _id: { __connect_topic: TOPIC, __connect_partition: 0, __connect_offset: 12 }, topic: 'news', offset: 3 });
});

test('MongoDB sink collection names keep dollar signs of the source table', async (t) => {
  const server = await startServer(t);
  const task = await startSink(t, server, { 'collection.name.format': 'copy_${source.table}' });
  await task.put([sinkRecord(1, envelope('c', null, { id: 1, name: 'one' }, rowSchema, 'LOG$$1'))]);
  await task.flush();
  assert.equal(written(server, 'target.copy_LOG$$1').length, 1);
});

test('MongoDB connectors use the BSON types of the installed driver when another bson major is installed beside it', async (t) => {
  const server = await startServer(t);
  server.insert('shop.items', { _id: new ObjectId('00112233445566778899aabb') });
  const directory = await mkdtemp(join(tmpdir(), 'debezium-bson-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const bson = await readFile(fileURLToPath(import.meta.resolve('bson')), 'utf8');
  const nextMajor = bson.replace(/(BSON_MAJOR_VERSION = )(\d+)/, (_match, name, major) => name + (Number(major) + 1));
  assert.notEqual(nextMajor, bson);
  await writeFile(join(directory, 'bson.mjs'), nextMajor);
  const script = `
    import { registerHooks } from 'node:module';
    registerHooks({ resolve: (specifier, context, next) => specifier === 'bson' && !context.parentURL.includes('/node_modules/')
      ? { url: ${JSON.stringify(pathToFileURL(join(directory, 'bson.mjs')).href)}, shortCircuit: true } : next(specifier, context) });
    const { MongoDbSourceConnector } = await import(${JSON.stringify(new URL('../dist/mongodb/index.js', import.meta.url).href)});
    const task = new MongoDbSourceConnector({ connectionString: ${JSON.stringify(server.uri)}, topicPrefix: 'rs' }).taskFactory().create();
    const signal = new AbortController().signal;
    await task.start({}, { config: {}, signal, offsets: { getOffset: async () => null }, raiseError() {} });
    const [record] = await task.poll();
    console.log(record.key.get('id'), typeof record.sourceOffset.resume_token);
    await task.stop();
  `;
  const { stdout } = await promisify(execFile)(process.execPath, ['--input-type=module', '-e', script], { timeout: 20_000 });
  assert.equal(stdout.trim(), '{"$oid": "00112233445566778899aabb"} string');
});

test('MongoDB stops when an incremental snapshot fails after its first documents', async (t) => {
  const server = await startServer(t);
  for (const id of [1, 2, 3, 4, 5]) server.insert('shop.items', item(id));
  const run = await start(t, server, signalOptions);
  let finds = 0;
  server.failures.push({ matches: (command) => command.find === 'items' && ++finds === 3, times: 1, error: new CommandError(13, 'Unauthorized', 'not authorized on shop') });
  server.insert('dbz.signals', snapshotOf('shop.items'));
  await assert.rejects(run.until((records) => reads(records).length >= 5, 'the incremental snapshot'), /not authorized/);
  assert.ok(reads(run.records).length < 5);
});

function snapshotWarnings(t) {
  const warnings = [];
  const listener = ({ code, message }) => { if (/^DEBEZIUM_S(?:IGNAL|NAPSHOT)_/.test(code)) warnings.push(message); };
  process.on('warning', listener);
  t.after(() => process.off('warning', listener));
  return warnings;
}

test('MongoDB reports signals it cannot carry out and skips a collection whose first page fails', async (t) => {
  const warnings = snapshotWarnings(t);
  const server = await startServer(t);
  for (const id of [1, 2, 3]) {
    server.insert('shop.items', item(id));
    server.insert('shop.other', item(id));
  }
  const run = await start(t, server, signalOptions);
  server.insert('dbz.signals', snapshotOf('shop.unknown'));
  server.insert('dbz.signals', signal('execute-snapshot', 'no JSON'));
  let finds = 0;
  server.failures.push({ matches: (command) => command.find === 'items' && ++finds === 2, times: 1, error: new CommandError(292, 'QueryExceededMemoryLimitNoDiskUseAllowed', 'too much memory') });
  server.insert('dbz.signals', signal('execute-snapshot', { type: 'INCREMENTAL', 'data-collections': ['shop.items', 'shop.other'], 'surrogate-key': null }));
  await run.until((records) => reads(records).length === 3, 'the next collection');
  assert.ok(run.records.every((record) => record.topic.endsWith('.other') || record.value?.get('op') !== 'r'));
  assert.deepEqual(warnings.map((message) => message.split(' ')[0]), ['Ignored', 'Ignored', 'Skipped']);
});

test('MongoDB stop signals inside a window only stop earlier requests, also after a restart', async (t) => {
  const server = await startServer(t);
  for (const id of [1, 2, 3, 4, 5]) server.insert('shop.items', item(id));
  const offsets = { value: null };
  const run = await start(t, server, signalOptions, offsets);
  let finds = 0;
  server.failures.push({ matches: (command) => {
    if (command.find !== 'items') return false;
    finds++;
    if (finds === 2) server.insert('dbz.signals', signal('stop-snapshot', '{}'));
    if (finds === 4) {
      server.insert('dbz.signals', signal('stop-snapshot', '{}'));
      server.insert('dbz.signals', snapshotOf('shop.items'));
    }
    return false;
  }, times: 1 });
  server.insert('dbz.signals', snapshotOf('shop.items'));
  await run.until((records) => reads(records).length === 2, 'the open chunk');
  await delay(100);
  await run.stop();
  const second = await start(t, server, signalOptions, offsets);
  await delay(300);
  assert.deepEqual(reads(second.records), []);
  server.insert('dbz.signals', snapshotOf('shop.items'));
  await second.until((records) => reads(records).length === 7, 'the request after the second stop');
});

test('MongoDB incremental snapshots continue while many documents change', async (t) => {
  const server = await startServer(t);
  for (const id of [1, 2, 3]) server.insert('shop.items', item(id));
  const run = await start(t, server, { ...signalOptions, snapshotFetchSize: 1, maxBufferedBatches: 8 });
  let finds = 0;
  server.failures.push({ matches: (command) => {
    if (command.find === 'items' && ++finds === 2) for (let id = 100; id < 120; id++) server.insert('shop.items', item(id));
    return false;
  }, times: 1 });
  server.insert('dbz.signals', snapshotOf('shop.items'));
  await run.until((records) => new Set(summaries(records)).size >= 23, 'the snapshot and the changes');
});

test('MongoDB carries out a signal that arrives while the server is away', async (t) => {
  const server = await startServer(t);
  for (const id of [1, 2, 3]) server.insert('shop.items', item(id));
  const run = await start(t, server, { ...signalOptions, connectionString: server.impatientUri });
  server.failures.push({ matches: (command) => command.listDatabases !== undefined, times: 1, error: 'outage' });
  await run.task.handleSignal({ id: 'one', type: 'execute-snapshot', data: '{"type":"INCREMENTAL","data-collections":["shop.items"]}' });
  await run.until((records) => reads(records).length === 3, 'the snapshot');
});
