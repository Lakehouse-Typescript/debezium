import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { setTimeout as delay } from 'node:timers/promises';
import { test } from 'node:test';
import {
  DebeziumServer, HttpServerSink, KinesisServerSink, MemorySourceOffsetStore, RedisServerSink, Schema, SnsServerSink,
  SourceRecord, SqsServerSink, Struct,
} from '../dist/index.js';

const options = { timeout: 15_000 };

function record(value, headers = [], key = 'k') {
  return new SourceRecord({
    sourcePartition: {}, sourceOffset: {}, topic: 'orders', keySchema: Schema.STRING_SCHEMA, key,
    valueSchema: value === null ? null : Schema.STRING_SCHEMA, value, headers,
  });
}

async function httpServer(t, handle) {
  const sockets = new Set();
  const server = createServer(async (request, response) => {
    let body = '';
    for await (const chunk of request) body += chunk;
    sockets.add(request.socket);
    handle(request, response, body);
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  t.after(() => { server.closeAllConnections(); server.close(); });
  return { url: `http://127.0.0.1:${server.address().port}`, sockets };
}

test('HTTP sink retries when the token endpoint is briefly unavailable', options, async (t) => {
  let tokenRequests = 0;
  const delivered = [];
  const { url } = await httpServer(t, (request, response, body) => {
    if (request.url === '/token') {
      tokenRequests += 1;
      response.statusCode = tokenRequests === 1 ? 503 : 200;
      response.end(JSON.stringify({ access_token: 'token', expires_in: 3600 }));
      return;
    }
    delivered.push(body);
    response.end();
  });
  const sink = new HttpServerSink({
    url, retryIntervalMs: 1,
    authentication: { type: 'oauth2', clientId: 'id', clientSecret: 'test-secret', tokenUrl: `${url}/token` },
  });
  sink.start();
  await sink.writeBatch([record('one')]);
  assert.deepEqual(delivered, ['one']);
});

test('HTTP sink asks for a new token when the server no longer accepts the old one', options, async (t) => {
  let issued = 0;
  let valid = 1;
  const delivered = [];
  const { url } = await httpServer(t, (request, response, body) => {
    if (request.url === '/token') {
      response.end(JSON.stringify({ access_token: `token${++issued}`, expires_in: 3600 }));
      return;
    }
    if (request.headers.authorization !== `Bearer token${valid}`) response.statusCode = 401;
    else delivered.push(body);
    response.end();
  });
  const sink = new HttpServerSink({
    url, retryIntervalMs: 1,
    authentication: { type: 'oauth2', clientId: 'id', clientSecret: 'test-secret', tokenUrl: `${url}/token` },
  });
  sink.start();
  await sink.writeBatch([record('one')]);
  valid = 2;
  await sink.writeBatch([record('two')]);
  assert.deepEqual(delivered, ['one', 'two']);
});

test('HTTP sink logs in again when the JWT refresh token is rejected', options, async (t) => {
  const delivered = [];
  const { url } = await httpServer(t, (request, response, body) => {
    if (request.url === '/auth/refreshToken') response.statusCode = 401;
    if (request.url === '/') delivered.push(body);
    response.end(JSON.stringify({ jwt: 'jwt', jwt_refresh_token: 'refresh', expires_in: 0 }));
  });
  const sink = new HttpServerSink({
    url, retries: 1, authentication: { type: 'jwt', username: 'user', password: 'test-password', url },
  });
  sink.start();
  await sink.writeBatch([record('one')]);
  await sink.writeBatch([record('two')]);
  assert.deepEqual(delivered, ['one', 'two']);
});

test('HTTP sink reuses its connection when the server answers with a body', options, async (t) => {
  const { url, sockets } = await httpServer(t, (_request, response) => response.end('x'.repeat(200_000)));
  const sink = new HttpServerSink({ url });
  sink.start();
  await sink.writeBatch(Array.from({ length: 20 }, (_, id) => record(String(id))));
  assert.ok(sockets.size <= 2, `${sockets.size} connections for 20 events`);
});

test('SQS sink retries failures of the service and gives up on rejected requests', options, async () => {
  const awsError = (name, $metadata, extra = {}) => Object.assign(new Error(name), { name, $metadata, ...extra });
  const failures = [
    awsError('InternalFailure', { httpStatusCode: 500, attempts: 3 }),
    awsError('RequestThrottled', { httpStatusCode: 400, attempts: 3 }),
    awsError('TimeoutError', { attempts: 3 }),
  ];
  const sent = [];
  const sink = new SqsServerSink({
    region: 'eu-west-1', queueUrl: 'https://sqs/queue', retryIntervalMs: 1,
    client: { destroy() {}, async send({ input }) { const failure = failures.shift(); if (failure) throw failure; sent.push(input.MessageBody); } },
  });
  sink.start();
  await sink.writeBatch([record('one')]);
  assert.deepEqual(sent, ['one']);
  failures.push(awsError('AccessDenied', { httpStatusCode: 403 }));
  await assert.rejects(sink.writeBatch([record('two')]), /AccessDenied/);
  assert.deepEqual(sent, ['one']);
});

function snsSuccess(entries) {
  return { Successful: entries.map(({ Id }) => ({ Id, MessageId: 'message-' + Id })), Failed: [] };
}

function kinesisSuccess(entries) {
  return { FailedRecordCount: 0, Records: entries.map((_, i) => ({ ShardId: 'shard-0', SequenceNumber: String(i + 1) })) };
}

test('SQS and SNS sinks acknowledge tombstones without sending an empty message', options, async () => {
  const sent = [];
  const client = {
    destroy() {},
    async send({ input }) {
      const bodies = input.PublishBatchRequestEntries?.map(({ Message }) => Message) ?? [input.MessageBody];
      if (bodies.includes('')) throw Object.assign(new Error('Empty message'), { $metadata: { httpStatusCode: 400 } });
      sent.push(...bodies);
      return input.PublishBatchRequestEntries ? snsSuccess(input.PublishBatchRequestEntries) : {};
    },
  };
  for (const sink of [
    new SqsServerSink({ region: 'eu-west-1', queueUrl: 'https://sqs/queue', retryIntervalMs: 1, client }),
    new SnsServerSink({ region: 'eu-west-1', topicArn: 'arn:aws:sns:eu-west-1:1:topic', maxRetries: 1, client }),
  ]) {
    const records = [record('deleted'), record(null), record('next')];
    const acknowledged = [];
    sink.start();
    await sink.writeBatch(records, (item) => acknowledged.push(item));
    assert.deepEqual(sent.splice(0), ['deleted', 'next']);
    assert.equal(new Set(acknowledged).size, 3);
  }
});

test('SNS batches stay under the size limit with their attributes', options, async () => {
  const limit = 256 * 1024;
  const sent = [];
  const sink = new SnsServerSink({
    region: 'eu-west-1', topicArn: 'arn:aws:sns:eu-west-1:1:topic', maxRetries: 1,
    client: {
      destroy() {},
      async send({ input: { PublishBatchRequestEntries: entries } }) {
        const size = entries.reduce((total, { Message, MessageAttributes = {} }) => total + Message.length +
          Object.entries(MessageAttributes).reduce((sum, [name, { DataType, StringValue }]) => sum + name.length + DataType.length + StringValue.length, 0), 0);
        if (size > limit) throw new Error('BatchRequestTooLong');
        sent.push(...entries.map(({ Message }) => Message));
        return snsSuccess(entries);
      },
    },
  });
  sink.start();
  const header = { key: 'trace', schema: Schema.STRING_SCHEMA, value: 'h'.repeat(60_000) };
  await sink.writeBatch(Array.from({ length: 10 }, (_, id) => record(`event ${id}`, [header])));
  assert.deepEqual(sent, Array.from({ length: 10 }, (_, id) => `event ${id}`));
});

test('Kinesis requests stay under the size limit', options, async () => {
  const sent = [];
  const sizes = [];
  const sink = new KinesisServerSink({
    region: 'eu-west-1', maxRetries: 1,
    client: {
      destroy() {},
      async send({ input: { Records } }) {
        const size = Records.reduce((total, { Data, PartitionKey }) => total + Data.byteLength + PartitionKey.length, 0);
        if (size > 10 * 1024 * 1024) throw new Error('InvalidArgumentException');
        sent.push(...Records.map(({ Data }) => Data.byteLength));
        sizes.push(Records.length);
        return kinesisSuccess(Records);
      },
    },
  });
  sink.start();
  const records = Array.from({ length: 25 }, (_, id) => record('v'.repeat(1_000_000), [], String(id)));
  const acknowledged = [];
  await sink.writeBatch(records, (item) => acknowledged.push(item));
  assert.equal(sent.length, 25);
  assert.deepEqual(sizes, [10, 10, 5]);
  assert.deepEqual(acknowledged, records);
});

const fifoTopic = 'arn:aws:sns:eu-west-1:1:orders.fifo';
const kinesisFailure = { ErrorCode: 'InternalFailure', ErrorMessage: 'retry' };
const snsFailure = (Id) => ({ Id, Code: 'InternalError', SenderFault: false });

function awsSink(Sink, send, overrides = {}) {
  const sink = new Sink({
    region: 'eu-west-1', maxRetries: 1, retryIntervalMs: 0,
    client: { destroy() {}, async send({ input }) { return send(input); } },
    ...overrides,
  });
  sink.start();
  return sink;
}

for (const Sink of [KinesisServerSink, SnsServerSink]) {
  const kinesis = Sink === KinesisServerSink;
  const success = (input) => kinesis ? kinesisSuccess(input.Records) : snsSuccess(input.PublishBatchRequestEntries);

  test(Sink.name + ' always sends once and counts retries after the first request', options, async () => {
    for (const maxRetries of [0, 1, 2]) {
      let attempts = 0;
      const sink = awsSink(Sink, (input) => {
        attempts++;
        if (attempts <= maxRetries) { throw new Error('brief failure'); }
        return success(input);
      }, { maxRetries });
      const sent = [];
      await sink.writeBatch([record('one')], (item) => sent.push(item.value));
      assert.deepEqual([attempts, sent], [maxRetries + 1, ['one']]);
      sink.close();
    }
  });

  test(Sink.name + ' retries only failed writes before sending another change for the same key or group', options, async () => {
    const records = [record('other', [], 'b'), record('paid', [], 'a'), record('shipped', [], 'c'), record('deleted', [], 'a')];
    const requests = [];
    const applied = [];
    const sink = awsSink(Sink, (input) => {
      const entries = input.Records ?? input.PublishBatchRequestEntries;
      const values = entries.map((entry) => entry.Message ?? entry.Data.toString());
      requests.push(values);
      if (requests.length === 1) {
        applied.push(...values.filter((value) => value !== 'paid'));
        const result = success(input);
        if (kinesis) {
          result.Records[1] = kinesisFailure;
          result.FailedRecordCount = 1;
        } else {
          result.Successful.splice(1, 1);
          result.Successful.reverse();
          result.Failed.push(snsFailure('1'));
        }
        return result;
      }
      if (!kinesis && values[0] === 'paid') { assert.equal(entries[0].Id, '1'); }
      applied.push(...values);
      return success(input);
    }, { topicArn: fifoTopic });
    const acknowledged = [];
    await sink.writeBatch(records, (item) => acknowledged.push(item));
    assert.deepEqual(requests, [['other', 'paid', 'shipped'], ['paid'], ['deleted']]);
    assert.deepEqual(applied, ['other', 'shipped', 'paid', 'deleted']);
    assert.deepEqual(acknowledged, records);
    sink.close();
  });

  test(Sink.name + ' counts partial failures and request errors against one retry budget', options, async () => {
    const sizes = [];
    const sink = awsSink(Sink, (input) => {
      sizes.push((input.Records ?? input.PublishBatchRequestEntries).length);
      if (sizes.length === 2) { throw new Error('brief failure'); }
      if (sizes.length === 3) { return success(input); }
      if (kinesis) {
        return { Records: [kinesisFailure, ...kinesisSuccess([1]).Records], FailedRecordCount: 1 };
      }
      return { Successful: [{ Id: '1', MessageId: 'message-1' }], Failed: [snsFailure('0')] };
    });
    const acknowledged = [];
    await assert.rejects(sink.writeBatch([record('one', [], 'a'), record('two', [], 'b')], (item) => acknowledged.push(item)),
      (error) => error.cause?.message === 'brief failure');
    assert.deepEqual(sizes, [2, 1]);
    assert.deepEqual(acknowledged, []);
    sink.close();
  });

  test(Sink.name + ' fills requests up to the entry limit and rejects an oversized record locally', options, async () => {
    const limit = kinesis ? 500 : 10;
    const sizes = [];
    const sink = awsSink(Sink, (input) => {
      sizes.push((input.Records ?? input.PublishBatchRequestEntries).length);
      return success(input);
    });
    await sink.writeBatch(Array.from({ length: limit + 1 }, (_, index) => record('event', [], kinesis ? String(index) : 'same')));
    const oversized = kinesis
      ? record('x'.repeat(10 * 1024 * 1024), [], 'k')
      : record('x'.repeat(256 * 1024 - 1), [{ key: 'id', value: '1' }]);
    await assert.rejects(sink.writeBatch([oversized], assert.fail), /request limit/);
    assert.deepEqual(sizes, [limit, 1]);
    sink.close();
  });

  test(Sink.name + ' rejects incomplete or contradictory receipts without acknowledging or retrying', options, async () => {
    const ok = kinesisSuccess([1]).Records[0];
    const [first, second] = snsSuccess([{ Id: '0' }, { Id: '1' }]).Successful;
    const invalid = kinesis ? [
      {}, { Records: [ok] }, { Records: [ok, ok, ok] }, { Records: [ok, {}] },
      { Records: [ok, { ShardId: 'shard-0' }] }, { Records: [ok, { SequenceNumber: '7' }] },
      { Records: [ok, { ...ok, ...kinesisFailure }] }, { Records: [ok, ok], FailedRecordCount: 1 },
      { Records: [ok, kinesisFailure], FailedRecordCount: 0 },
    ] : [
      {}, { Successful: [], Failed: [] }, { Successful: [first] }, { Successful: [first, first] },
      { Successful: [first, { Id: '1' }] }, { Successful: [first, second], Failed: [snsFailure('1')] },
      { Successful: [first], Failed: [snsFailure('2')] }, { Successful: [first], Failed: [snsFailure(undefined)] },
      { Failed: [snsFailure('0'), snsFailure('0')] },
    ];
    for (const response of invalid) {
      let calls = 0;
      const sink = awsSink(Sink, () => { calls++; return response; });
      const acknowledged = [];
      await assert.rejects(sink.writeBatch([record('one', [], 'a'), record('two', [], 'b')], (item) => acknowledged.push(item)),
        /response|receipt/i);
      assert.deepEqual([calls, acknowledged], [1, []]);
      sink.close();
    }
  });

  test(Sink.name + ' leaves the source offset at the last confirmed request after a missing receipt', options, async () => {
    const offsets = new MemorySourceOffsetStore();
    const partition = { server: 'store' };
    const rows = [1, 2, 3].map((position) => new SourceRecord({
      sourcePartition: partition, sourceOffset: { position }, topic: position <= 2 ? 'orders' : 'refunds',
      key: String(position), value: String(position),
    }));
    let polled = false;
    let calls = 0;
    const sink = new Sink({
      region: 'eu-west-1', maxRetries: 1, retryIntervalMs: 0,
      client: {
        destroy() {},
        async send({ input }) {
          if (++calls === 1) { return success(input); }
          return kinesis ? { Records: [], FailedRecordCount: 0 } : { Successful: [], Failed: [] };
        },
      },
    });
    const server = new DebeziumServer({
      config: {}, offsets, sink, formatRecord: (item) => item,
      connector: {
        version: () => '1', start() {}, stop() {}, taskConfigs: () => [{}],
        taskFactory: () => ({ create: () => ({
          start() {}, stop() {}, isFinished: () => polled,
          async poll() { if (polled) { return null; } polled = true; return rows; },
        }) }),
      },
    });
    await assert.rejects(server.run(), /response|receipt/i);
    assert.equal(calls, 2);
    assert.deepEqual(await offsets.getOffset(partition), { position: 2 });
  });
}

test('SNS sender faults stop the batch immediately', options, async () => {
  let calls = 0;
  const sink = awsSink(SnsServerSink, () => {
    calls++;
    return { Failed: [{ Id: '0', Code: 'InvalidParameter', SenderFault: true }] };
  });
  await assert.rejects(sink.writeBatch([record('one')], assert.fail), /InvalidParameter/);
  assert.equal(calls, 1);
  sink.close();
});

test('Kinesis keeps changes in source order when topics share a stream and partition key', options, async () => {
  const rows = ['orders', 'refunds', 'orders'].map((topic, index) => new SourceRecord({
    sourcePartition: {}, sourceOffset: { index }, topic, key: 'id', value: String(index),
  }));
  const requests = [];
  const sink = awsSink(KinesisServerSink, ({ StreamName, Records }) => {
    requests.push([StreamName, ...Records.map(({ Data }) => Data.toString())]);
    return kinesisSuccess(Records);
  }, { streamNameMapper: () => 'store' });
  await sink.writeBatch(rows);
  assert.deepEqual(requests, [['store', '0'], ['store', '1'], ['store', '2']]);
  sink.close();
});

test('SNS FIFO groups use the Connect key values and honor the group header across different keys', options, async () => {
  const schema = Schema.struct([{ name: 'id', schema: Schema.INT64_SCHEMA }]);
  const row = (id, headers = []) => new SourceRecord({
    sourcePartition: {}, sourceOffset: {}, topic: 'orders', keySchema: schema,
    key: new Struct(schema).put('id', id), value: 'payload', headers,
  });
  const groups = [];
  const sink = awsSink(SnsServerSink, ({ PublishBatchRequestEntries: entries }) => {
    groups.push(entries.map(({ MessageGroupId }) => MessageGroupId));
    return snsSuccess(entries);
  }, { topicArn: fifoTopic });
  const header = [{ key: 'aggregateId', value: 'same-order' }];
  await sink.writeBatch([row(9007199254740992n), row(9007199254740993n), row(1n, header), row(2n, header)]);
  assert.deepEqual(groups, [['{"id":9007199254740992}', '{"id":9007199254740993}', 'same-order'], ['same-order']]);
  sink.close();
});

test('a server can stop while Redis is over its memory limit', options, async () => {
  let checks = 0;
  const written = [];
  const sink = new RedisServerSink({
    address: 'localhost:6379', memoryLimitMb: 1, waitRetryDelayMs: 1,
    client: {
      async connect() {}, async ping() {}, destroy() {},
      async infoMemory() { checks += 1; return 'used_memory:2000000\r\nmaxmemory:0\r\n'; },
      async xAdd(stream) { written.push(stream); return '1-0'; },
    },
  });
  const offsets = new MemorySourceOffsetStore();
  let polled = false;
  const server = new DebeziumServer({
    config: {}, offsets, sink, formatRecord: (item) => item,
    connector: {
      version: () => '1', start() {}, stop() {}, taskConfigs: () => [{}],
      taskFactory: () => ({ create: () => ({
        start() {}, stop() {},
        async poll() { if (polled) return null; polled = true; return [record('one')]; },
      }) }),
    },
  });
  server.start();
  while (checks < 3) await delay(1);
  await assert.rejects(Promise.race([server.stop(), delay(3_000)]), /memory limit; 1 record\(s\) will be sent after a restart/);
  assert.deepEqual(written, []);
});
