import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import { test } from 'node:test';
import { RetriableConnectError, SinkRecord, SinkWorker } from '../dist/index.js';

const partition = { topic: 'events', partition: 0 };

function sinkRecord(offset, topic = 'events') {
  return new SinkRecord({ topic, kafkaPartition: 0, kafkaOffset: BigInt(offset), value: `v${offset}` });
}

function connectorFor(...tasks) {
  return {
    version: () => 'test', start() {}, stop() {}, taskConfigs: () => tasks.map(() => ({})),
    taskFactory: () => ({ create: () => tasks.shift() }),
  };
}

function sourceFor(run) {
  const commits = [];
  return {
    commits,
    async run(_subscription, handlers, signal) {
      await run(handlers, signal);
      if (!signal.aborted) await new Promise((resolve) => signal.addEventListener('abort', resolve, { once: true }));
    },
    async commitOffsets(offsets) { commits.push(...offsets.map((entry) => entry.offset.offset)); },
    pause() {}, resume() {}, stop() {}, close() {},
  };
}

test('a batch rejected with a retriable error is delivered again until the task accepts it', async () => {
  const puts = [];
  const task = {
    start() {}, stop() {},
    async put(records) {
      puts.push(records.map((record) => record.value));
      if (puts.length < 4) throw new RetriableConnectError('target is restarting');
    },
  };
  const delivered = Promise.withResolvers();
  const source = sourceFor(async (handlers) => {
    await handlers.onPartitionsAssigned([partition]);
    await handlers.processRecords([sinkRecord(0), sinkRecord(1)]);
    delivered.resolve();
  });
  const worker = new SinkWorker({ connector: connectorFor(task), config: { topics: 'events' }, source, retryDelayMs: 1 });
  const run = worker.run();
  await Promise.race([delivered.promise, run]);
  assert.deepEqual(puts, Array.from({ length: 4 }, () => ['v0', 'v1']));
  assert.deepEqual(source.commits, [2n]);
  await worker.stop();
  await run;
});

test('an explicit retry limit still fails the task without a commit', async () => {
  const failure = new RetriableConnectError('target is down');
  const task = { start() {}, stop() {}, async put() { throw failure; } };
  const source = sourceFor(async (handlers) => {
    await handlers.onPartitionsAssigned([partition]);
    await handlers.processRecords([sinkRecord(0)]);
  });
  const worker = new SinkWorker({ connector: connectorFor(task), config: { topics: 'events' }, source, retryTimeoutMs: 0 });
  await assert.rejects(worker.run(), failure);
  assert.deepEqual(source.commits, []);
});

test('stopping while a batch waits for redelivery is a clean stop and commits nothing', async () => {
  const states = [];
  const rejected = Promise.withResolvers();
  const task = {
    start() {}, stop() {},
    async put() { rejected.resolve(); throw new RetriableConnectError('target is down'); },
  };
  const source = sourceFor(async (handlers) => {
    await handlers.onPartitionsAssigned([partition]);
    await handlers.processRecords([sinkRecord(0)]);
  });
  const worker = new SinkWorker({
    connector: connectorFor(task), config: { topics: 'events' }, source, retryTimeoutMs: -1, retryDelayMs: 60_000,
    onTaskStateChange: ({ state }) => states.push(state),
  });
  const run = worker.run();
  await rejected.promise;
  await delay(5);
  await worker.stop();
  await run;
  assert.deepEqual(states, ['STARTING', 'RUNNING', 'STOPPED']);
  assert.deepEqual(source.commits, []);
});

test('records are written again when the flush after them fails with a retriable error', async () => {
  let buffer = [];
  const written = [];
  let flushes = 0;
  const task = {
    start() {}, stop() {},
    async put(records) { buffer.push(...records.map((record) => record.value)); },
    async flush() {
      const pending = buffer;
      buffer = [];
      if (flushes++ === 0) throw new RetriableConnectError('write failed');
      written.push(...pending);
    },
  };
  const delivered = Promise.withResolvers();
  const source = sourceFor(async (handlers) => {
    await handlers.onPartitionsAssigned([partition]);
    await handlers.processRecords([sinkRecord(0)]);
    delivered.resolve();
  });
  const worker = new SinkWorker({
    connector: connectorFor(task), config: { topics: 'events' }, source, retryTimeoutMs: 5000, retryDelayMs: 1,
  });
  const run = worker.run();
  await Promise.race([delivered.promise, run]);
  assert.deepEqual(written, ['v0']);
  assert.deepEqual(source.commits, [1n]);
  await worker.stop();
  await run;
});

test('a failing task waits for the batches of other tasks before they are closed', async () => {
  const events = [];
  const failure = new Error('constraint violation');
  const task = {
    start() {},
    open(partitions) { this.topic = partitions[0].topic; },
    async put() {
      if (this.topic === 'a') throw failure;
      await delay(30);
      events.push(`${this.topic} written`);
    },
    close() { events.push(`${this.topic} closed`); },
    stop() {},
  };
  const source = sourceFor(async (handlers) => {
    await handlers.onPartitionsAssigned([{ topic: 'a', partition: 0 }]);
    await handlers.onPartitionsAssigned([{ topic: 'b', partition: 0 }]);
    await handlers.processRecords([sinkRecord(0, 'a'), sinkRecord(0, 'b')]);
  });
  const worker = new SinkWorker({
    connector: connectorFor(Object.create(task), Object.create(task)), config: { topics: 'a,b' }, source, maxTasks: 2,
  });
  await assert.rejects(worker.run(), failure);
  assert.deepEqual(events, ['b written', 'a closed', 'b closed']);
});
