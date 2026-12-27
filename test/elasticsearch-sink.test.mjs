import assert from 'node:assert/strict';
import test from 'node:test';
import { Client } from '@elastic/elasticsearch';
import { Envelope, Schema, SinkRecord, Struct } from '../dist/index.js';
import { ElasticsearchServerSink, ElasticsearchSinkConnector } from '../dist/elasticsearch/index.js';

const optional = (type, options = {}) => Schema.primitive(type, { optional: true, ...options });
const named = (type, name, parameters = {}) => optional(type, { name, version: 1, parameters });
const decimal = (scale) => named('bytes', 'org.apache.kafka.connect.data.Decimal', { scale: String(scale) });
const struct = (fields, options) => Schema.struct(Object.entries(fields).map(([name, schema]) => ({ name, schema })), options);
const fill = (schema, values) => Object.entries(values).reduce((result, [name, value]) => result.put(name, value), new Struct(schema));
const idKey = struct({ id: Schema.INT32_SCHEMA });
let offset = 0n;
const event = (record) => new SinkRecord({ topic: 'orders', kafkaPartition: 0, kafkaOffset: offset++, ...record });
const row = (id, value, options = {}) => event({ keySchema: idKey, key: fill(idKey, { id }), valueSchema: null, value, ...options });
const sourceSchema = struct({ table: optional('string') });
const envelope = (operation, before, after, options = {}) => row(options.id ?? 1, { op: operation, before, after, source: { table: 'orders' } });
const requestError = (name, statusCode) => Object.assign(new Error(name), { name, ...(statusCode === undefined ? {} : { meta: { statusCode } }) });

/** Applies bulk operations like Elasticsearch does. `answer` can replace the result of an operation or fail the request. */
function fakeElasticsearch(answer = () => undefined, documents = new Map()) {
  const log = [];
  let requests = 0;
  const merge = (target, patch) => {
    const result = { ...target };
    for (const [name, value] of Object.entries(patch)) {
      result[name] = value !== null && typeof value === 'object' && !Array.isArray(value) ? merge(result[name] ?? {}, value) : value;
    }
    return result;
  };
  const apply = (kind, id, body) => {
    if (kind === 'delete') return documents.delete(id) ? 200 : 404;
    if (kind === 'create' && documents.has(id)) return 409;
    if (kind === 'update') {
      if (!documents.has(id) && !body.doc_as_upsert) return 404;
      documents.set(id, merge(documents.get(id) ?? {}, body.doc));
    } else documents.set(id, body);
    return 200;
  };
  const client = {
    async bulk({ operations }) {
      const request = requests++;
      const items = [];
      for (let index = 0; index < operations.length; index++) {
        const [[kind, { _index, _id }]] = Object.entries(operations[index]);
        const body = kind === 'delete' ? undefined : operations[++index];
        const status = answer({ request, kind, id: _id, apply: () => apply(kind, _id, body) }) ?? apply(kind, _id, body);
        log.push(`${kind} ${_index}/${_id} ${status}`);
        items.push({ [kind]: { status, ...(status < 300 ? {} : { error: { type: 'failed' } }) } });
      }
      return { items };
    },
    async close() {},
    indices: {
      async exists({ index }) { log.push(`exists ${index}`); return true; },
      async create({ index }) { log.push(`create-index ${index}`); },
      async delete({ index }) { log.push(`delete-index ${index}`); documents.clear(); },
      async refresh({ index }) { log.push(`refresh ${index}`); },
    },
    async deleteByQuery({ index }) { log.push(`delete-by-query ${index}`); },
  };
  return { client, log, documents, requests: () => requests };
}

async function write(records, config = {}, fake = fakeElasticsearch()) {
  const connector = new ElasticsearchSinkConnector({ createClient: () => fake.client });
  connector.start({ 'connection.url': 'http://localhost:9200', 'retry.backoff.ms': '0', ...config }, {});
  const task = connector.taskFactory().create();
  await task.start({}, {});
  try {
    await task.put(records);
    await task.flush([]);
  } finally {
    await task.stop();
  }
  return fake;
}

test('documents keep the meaning of Connect values', async () => {
  const scaled = struct({ scale: Schema.INT32_SCHEMA, value: Schema.BYTES_SCHEMA }, { optional: true, name: 'io.debezium.data.VariableScaleDecimal' });
  const schema = struct({
    big: optional('int64'), small: optional('int64'), price: decimal(2), exact: decimal(20), whole: decimal(0), oracle: scaled,
    real: optional('float32'), day: named('int32', 'io.debezium.time.Date'), clock: named('int64', 'io.debezium.time.MicroTime'),
    at: named('int64', 'io.debezium.time.MicroTimestamp'), millis: named('int64', 'org.apache.kafka.connect.data.Timestamp'),
    raw: optional('bytes'), days: Schema.array(named('int32', 'io.debezium.time.Date'), { optional: true }), text: optional('string'), none: optional('string'),
  });
  const value = fill(schema, {
    big: 9_007_199_254_740_993n, small: 5n, price: Buffer.from([0x04, 0xd2]), exact: Buffer.from('0de0b6b3a7640001', 'hex'),
    whole: Buffer.from([0x05]), oracle: fill(scaled, { scale: 1, value: Buffer.from([0x0f]) }), real: Math.fround(0.1), day: 19_675,
    clock: 3_723_000_100n, at: -1n, millis: 1_700_000_000_123n, raw: Buffer.from([1, 2, 3]), days: [0, null], text: 'é', none: null,
  });
  let body;
  const { client } = fakeElasticsearch();
  client.bulk = async ({ operations }) => {
    body = new Client({ node: 'http://localhost:9200' }).serializer.ndserialize(operations);
    return { items: [{ update: { status: 200 } }] };
  };
  await write([row(1, value, { valueSchema: schema })], {}, { client });
  assert.equal(body.split('\n')[1], '{"doc":{"big":9007199254740993,"small":5,"price":12.34,"exact":"0.01000000000000000001","whole":5,"oracle":1.5,' +
    '"real":0.1,"day":"2023-11-14","clock":"01:02:03.0001","at":"1969-12-31T23:59:59.999999Z","millis":"2023-11-14T22:13:20.123Z","raw":"AQID",' +
    '"days":["1970-01-01",null],"text":"é","none":null},"doc_as_upsert":true}');
});

test('decimal keys become readable document IDs', async () => {
  const keySchema = struct({ id: decimal(2), part: optional('int64') });
  const key = fill(keySchema, { id: Buffer.from([0x04, 0xd2]), part: 9_007_199_254_740_993n });
  const { documents } = await write([event({ keySchema, key, valueSchema: null, value: { a: 1 } })]);
  assert.deepEqual([...documents.keys()], ['12.34:9007199254740993']);
  const valueSchema = struct({ id: decimal(0), name: optional('string'), __op: optional('string') });
  const flat = (operation) => event({ valueSchema, value: fill(valueSchema, { id: Buffer.from([7]), name: 'x', __op: operation }) });
  const config = { 'primary.key.mode': 'record_value', 'primary.key.fields': 'id', 'document.id.non.key.ordering': 'last_write_wins' };
  assert.deepEqual([...(await write([flat('c')], config)).documents.keys()], ['7']);
  assert.equal((await write([flat('c'), flat('d')], config)).documents.size, 0);
});

test('a row with columns named op and source is not an envelope', async () => {
  const config = { 'truncate.mode': 'recreate', 'truncate.allowed.resources': 'orders' };
  for (const operation of ['t', 'd', 'c']) {
    const schema = struct({ op: optional('string'), source: optional('string') });
    for (const record of [row(1, { op: operation, source: 'web' }), row(1, fill(schema, { op: operation, source: 'web' }), { valueSchema: schema })]) {
      const { documents, log } = await write([record], config, fakeElasticsearch(undefined, new Map([['2', { kept: true }]])));
      assert.deepEqual([...documents], [['2', { kept: true }], ['1', { op: operation, source: 'web' }]]);
      assert.ok(!log.includes('delete-index orders'));
    }
  }
  const real = Envelope.defineSchema().withRecord(idKey.withOptional()).withSource(sourceSchema).withName('srv.orders.Envelope').build();
  const truncated = await write([event({ valueSchema: real.schema, value: real.truncate(fill(sourceSchema, { table: 'orders' }), 1) })], config);
  assert.ok(truncated.log.includes('delete-index orders'));
});

test('a batch leaves the same documents as its operations one by one', async () => {
  const merged = await write([row(1, { a: 1 }), row(1, { b: 2 })]);
  assert.deepEqual(merged.documents.get('1'), { a: 1, b: 2 });
  const replaced = await write([envelope('d', { id: 1 }, null), envelope('c', null, { b: 2 })], {},
    fakeElasticsearch(undefined, new Map([['1', { stale: true }]])));
  assert.deepEqual(replaced.documents.get('1'), { b: 2 });
  const methods = { 'write.method.per.operation': 'c:create,u:update' };
  const updated = await write([envelope('c', null, { a: 1 }), envelope('u', null, { a: 2 })], methods);
  assert.deepEqual(updated.documents.get('1'), { a: 2 });
  const recreated = await write([envelope('d', { id: 1 }, null), envelope('c', null, { a: 3 })], methods,
    fakeElasticsearch(undefined, new Map([['1', { a: 1 }]])));
  assert.deepEqual(recreated.documents.get('1'), { a: 3 });
});

test('operations that a later one covers are sent once', async () => {
  const { log } = await write([row(1, { a: 1, b: 1 }), row(1, { a: 2, b: 2 }), row(1, { a: 3, b: 3 })]);
  assert.deepEqual(log, ['exists orders', 'update orders/1 200']);
  const deleted = await write([row(1, { a: 1 }), row(1, null)]);
  assert.deepEqual(deleted.log, ['exists orders', 'delete orders/1 404']);
});

test('a retried operation does not overwrite a later one on the same document', async () => {
  const answers = [429];
  const { documents, log } = await write([row(1, { a: 1, b: 1 }), row(1, { a: 2 })], {}, fakeElasticsearch(() => answers.shift()));
  assert.deepEqual(documents.get('1'), { a: 2, b: 1 });
  assert.deepEqual(log.slice(1), ['update orders/1 429', 'update orders/1 200', 'update orders/1 200', 'update orders/1 200']);
});

test('rejected bulk requests and lost connections are retried', async () => {
  for (const error of [requestError('ResponseError', 429), requestError('ResponseError', 503), requestError('ConnectionError'), requestError('TimeoutError')]) {
    const fake = fakeElasticsearch(({ request }) => { if (request === 0) throw error; });
    await write([row(1, { a: 1 })], {}, fake);
    assert.deepEqual([fake.requests(), fake.documents.get('1')], [2, { a: 1 }]);
  }
  const rejected = fakeElasticsearch(() => { throw requestError('ResponseError', 503); });
  await assert.rejects(write([row(1, { a: 1 })], { 'max.retries': '2' }, rejected), /ResponseError/);
  assert.equal(rejected.requests(), 3);
  const unauthorized = fakeElasticsearch(() => { throw requestError('ResponseError', 401); });
  await assert.rejects(write([row(1, { a: 1 })], {}, unauthorized), /ResponseError/);
  assert.equal(unauthorized.requests(), 1);
});

test('create does not fail on a document that the same record wrote', async () => {
  const lostResponse = fakeElasticsearch(({ request, apply }) => {
    if (request === 0) { apply(); throw requestError('TimeoutError'); }
  });
  await write([row(1, { a: 1 })], { 'write.method': 'create' }, lostResponse);
  assert.deepEqual(lostResponse.documents.get('1'), { a: 1 });
  const redelivered = fakeElasticsearch(undefined, new Map([['orders:0:7', { a: 1 }]]));
  await write([row(1, { a: 1 }, { kafkaOffset: 7n })], { 'write.method': 'create', 'primary.key.mode': 'kafka' }, redelivered);
  await assert.rejects(write([row(1, { a: 1 })], { 'write.method': 'create' }, fakeElasticsearch(undefined, new Map([['1', {}]]))), /bulk write failed/);
});

test('an existing index is checked once', async () => {
  const { log } = await write([row(1, { a: 1 }), row(2, { a: 1 }), row(3, { a: 1 })]);
  assert.equal(log.filter((entry) => entry === 'exists orders').length, 1);
});

test('truncate clears documents that searches do not see yet, and accepts a missing index', async () => {
  const config = { 'truncate.mode': 'delete_by_query', 'truncate.allowed.resources': 'orders' };
  const { log } = await write([envelope('c', null, { a: 1 }), envelope('t', null, null)], config);
  assert.deepEqual(log.slice(1), ['update orders/1 200', 'refresh orders', 'delete-by-query orders']);
  const missing = fakeElasticsearch();
  missing.client.indices.refresh = missing.client.deleteByQuery = async () => { throw requestError('ResponseError', 404); };
  await write([envelope('t', null, null)], config, missing);
});

test('an index name with an unknown placeholder is an error', async () => {
  const name = (format) => write([envelope('c', null, { a: 1 })], { 'collection.name.format': format }).then(({ log }) => log[0]);
  assert.equal(await name('${source.table}_v1'), 'exists orders_v1');
  await assert.rejects(name('${source.table}_${source.schema}'), /source\.schema/);
  await assert.rejects(name('logs-${date:yyyy}'), /date:yyyy/);
});

test('tombstones are skipped when IDs come from the value', async () => {
  const config = { 'primary.key.mode': 'record_value', 'primary.key.fields': 'id', 'document.id.non.key.ordering': 'last_write_wins' };
  const { log } = await write([envelope('d', { id: 5 }, null), row(5, null)], config);
  assert.deepEqual(log, ['delete orders/5 404']);
  await assert.rejects(write([row(5, null)], { ...config, 'tombstone.mode': 'delete' }), /Document ID/);
});

test('Debezium Server rejects IDs from Kafka offsets, which it does not have', async () => {
  const sink = new ElasticsearchServerSink({ 'connection.url': 'http://localhost:9200', 'primary.key.mode': 'kafka' });
  await assert.rejects(sink.start(), /primary\.key\.mode=kafka/);
  await sink.close();
});

test('bulk requests span puts and flush only the final partial batch', async () => {
  const fake = fakeElasticsearch();
  const connector = new ElasticsearchSinkConnector({ createClient: () => fake.client });
  connector.start({ 'connection.url': 'http://localhost:9200', 'batch.size': '2' }, {});
  const task = connector.taskFactory().create();
  await task.start({}, {});
  try {
    await task.put([row(1, { n: 1 })]);
    assert.equal(fake.requests(), 0);
    await task.put([2, 3, 4, 5].map(n => row(n, { n })));
    assert.equal(fake.requests(), 2);
    await task.flush([]);
    assert.equal(fake.requests(), 3);
    assert.deepEqual([...fake.documents.values()].map(doc => doc.n), [1, 2, 3, 4, 5]);
  } finally {
    await task.stop();
  }
});
