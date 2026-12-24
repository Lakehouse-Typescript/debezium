import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { setTimeout as delay } from 'node:timers/promises';
import { test } from 'node:test';
import kafkajs from 'kafkajs';
import { JsonConverter, KafkaJsSinkRecordSource, SinkWorker } from '../dist/index.js';

const events = { REBALANCING: 'rebalancing', GROUP_JOIN: 'join', CRASH: 'crash' };

function groupError(type) {
  const error = new kafkajs.KafkaJSProtocolError({ message: type, type, code: 1, retriable: false });
  assert.equal(error.type, type);
  return error;
}

class FakeConsumer extends EventEmitter {
  events = events;
  commits = [];
  subscriptions = [];
  resolved = [];
  on(name, listener) { super.on(name, listener); return () => this.off(name, listener); }
  async connect() {}
  async disconnect() {}
  async stop() {}
  pause() {}
  resume() {}
  async subscribe(options) { this.subscriptions.push(options); }
  async run({ eachBatch }) { this.eachBatch = eachBatch; this.started?.(); }
  async commitOffsets(offsets) { this.commits.push(...offsets.map(({ partition, offset }) => [partition, offset])); }
  join(...partitions) { this.emit(events.GROUP_JOIN, { payload: { memberAssignment: { events: partitions } } }); }
  deliver(partition, messages, heartbeat = async () => {}) {
    return this.eachBatch({
      batch: { topic: 'events', partition, messages }, heartbeat,
      isRunning: () => true, isStale: () => false, resolveOffset: (offset) => this.resolved.push(offset),
    });
  }
}

function message(offset, value, key = null) {
  return { offset: String(offset), key, value, timestamp: '1', attributes: 0, headers: {} };
}

async function start({ config = {}, task = {}, sourceOptions = {}, workerOptions = {} } = {}) {
  const consumer = new FakeConsumer();
  const started = new Promise((resolve) => { consumer.started = resolve; });
  const source = new KafkaJsSinkRecordSource({
    kafka: { brokers: ['127.0.0.1:1'] }, consumer: { groupId: 'g' }, heartbeatIntervalMs: 5,
    converterConfig: { 'key.converter.schemas.enable': 'false', 'value.converter.schemas.enable': 'false' },
    keyConverter: new JsonConverter({ schemasEnable: false }), valueConverter: new JsonConverter({ schemasEnable: false }),
    ...sourceOptions,
  });
  source.consumer = consumer;
  const received = [];
  const worker = new SinkWorker({
    connector: {
      version: () => 'test', start() {}, stop() {}, taskConfigs: () => [{}],
      taskFactory: () => ({ create: () => ({
        start() {}, stop() {}, async put(records) { received.push(...records.map((record) => record.value)); }, ...task,
      }) }),
    },
    config: { topics: 'events', ...config }, source, retryDelayMs: 1, ...workerOptions,
  });
  const run = worker.run();
  run.catch(() => undefined);
  await Promise.race([started, run]);
  return { consumer, worker, run, received };
}

const json = (value) => Buffer.from(JSON.stringify(value));

test('a rebalance during a slow write is left to KafkaJS and does not fail the connector', async () => {
  const { consumer, worker, run, received } = await start({
    task: { async put(records) { await delay(40); received.push(...records.map((record) => record.value)); } },
  });
  consumer.join(0);
  const rebalance = groupError('REBALANCE_IN_PROGRESS');
  await assert.rejects(consumer.deliver(0, [message(0, json('a'))], async () => { throw rebalance; }), rebalance);
  assert.deepEqual(consumer.commits, [[0, '1']]);
  assert.deepEqual(consumer.resolved, []);
  consumer.emit(events.REBALANCING, { payload: {} });
  consumer.join(0, 1);
  await consumer.deliver(1, [message(0, json('b'))]);
  assert.deepEqual(received, ['a', 'b']);
  await worker.stop();
  await run;
});

test('a commit refused because of a rebalance is left to KafkaJS', async () => {
  const { consumer, worker, run } = await start();
  consumer.join(0);
  const commit = consumer.commitOffsets.bind(consumer);
  const rebalance = groupError('UNKNOWN_MEMBER_ID');
  consumer.commitOffsets = async () => { throw rebalance; };
  await assert.rejects(consumer.deliver(0, [message(0, json('a'))]), rebalance);
  consumer.commitOffsets = commit;
  // KafkaJS rejoins without a REBALANCING event after UNKNOWN_MEMBER_ID.
  consumer.join(0);
  await consumer.deliver(0, [message(0, json('a'))]);
  assert.deepEqual(consumer.commits, [[0, '1']]);
  await worker.stop();
  await run;
});

test('other heartbeat and commit failures still fail the connector', async () => {
  const { consumer, run } = await start();
  consumer.join(0);
  const denied = groupError('GROUP_AUTHORIZATION_FAILED');
  consumer.commitOffsets = async () => { throw denied; };
  await assert.rejects(consumer.deliver(0, [message(0, json('a'))]), denied);
  await assert.rejects(run, (error) => error === denied || error.errors?.includes(denied));
});

test('errors.tolerance=all skips and reports messages that cannot be converted', async () => {
  const reports = [];
  const { consumer, worker, run, received } = await start({
    config: { name: 'sink', 'errors.tolerance': 'all', 'errors.deadletterqueue.topic.name': 'dlq' },
    workerOptions: { errorReporter: { report(failure) { reports.push(failure); } } },
  });
  consumer.join(0);
  await consumer.deliver(0, [message(0, json('a')), message(1, Buffer.from('{oops')), message(2, json('c'))]);
  await consumer.deliver(0, [message(3, json('d'), Buffer.from('{bad key'))]);
  assert.deepEqual(received, ['a', 'c']);
  assert.deepEqual(consumer.commits, [[0, '3'], [0, '4']]);
  assert.deepEqual(reports.map(({ stage, record }) => [stage, record.originalKafkaOffset]), [
    ['VALUE_CONVERTER', 1n], ['KEY_CONVERTER', 3n],
  ]);
  assert.equal(reports[0].record.value.toString(), '{oops');
  assert.equal(reports[1].record.key.toString(), '{bad key');
  await worker.stop();
  await run;
});

test('without tolerance a message that cannot be converted fails the connector and is not committed', async () => {
  const { consumer, run } = await start();
  consumer.join(0);
  await assert.rejects(consumer.deliver(0, [message(0, Buffer.from('{oops'))]), /not valid JSON/);
  await assert.rejects(run, /not valid JSON/);
  assert.deepEqual(consumer.commits, []);
});

test('a new group reads topics from the beginning', async () => {
  const { consumer, worker, run } = await start();
  assert.equal(consumer.subscriptions[0].fromBeginning, true);
  await worker.stop();
  await run;
});

test('topics.regex matches whole topic names and never internal topics', async () => {
  const { consumer, worker, run } = await start({ config: { topics: '', 'topics.regex': 'orders|.*_offsets' } });
  const { topic } = consumer.subscriptions[0];
  assert.deepEqual(
    ['orders', 'orders-archive', 'old-orders', 'my_offsets', '__consumer_offsets'].filter((name) => topic.test(name)),
    ['orders', 'my_offsets'],
  );
  await worker.stop();
  await run;
});
