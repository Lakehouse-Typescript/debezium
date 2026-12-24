import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { setTimeout as delay } from 'node:timers/promises';
import { test } from 'node:test';
import {
  DebeziumServer, HttpServerSink, KinesisServerSink, MemorySourceOffsetStore, RedisServerSink, Schema, SnsServerSink,
  SourceRecord, SqsServerSink,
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

test('SQS and SNS sinks acknowledge tombstones without sending an empty message', options, async () => {
  const sent = [];
  const client = {
    destroy() {},
    async send({ input }) {
      const bodies = input.PublishBatchRequestEntries?.map(({ Message }) => Message) ?? [input.MessageBody];
      if (bodies.includes('')) throw Object.assign(new Error('Empty message'), { $metadata: { httpStatusCode: 400 } });
      sent.push(...bodies);
      return { Successful: [], Failed: [] };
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
        return { Successful: [], Failed: [] };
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
  const sink = new KinesisServerSink({
    region: 'eu-west-1', maxRetries: 1,
    client: {
      destroy() {},
      async send({ input: { Records } }) {
        const size = Records.reduce((total, { Data, PartitionKey }) => total + Data.byteLength + PartitionKey.length, 0);
        if (size > 10 * 1024 * 1024) throw new Error('InvalidArgumentException');
        sent.push(...Records.map(({ Data }) => Data.byteLength));
        return { FailedRecordCount: 0, Records: Records.map(() => ({ SequenceNumber: '1' })) };
      },
    },
  });
  sink.start();
  const records = Array.from({ length: 25 }, () => record('v'.repeat(1_000_000)));
  const acknowledged = [];
  await sink.writeBatch(records, (item) => acknowledged.push(item));
  assert.equal(sent.length, 25);
  assert.deepEqual(acknowledged, records);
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
