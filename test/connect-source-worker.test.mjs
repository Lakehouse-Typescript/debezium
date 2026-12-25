import { acknowledge } from './fixtures/kafka-receipts.mjs';
import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import { test } from 'node:test';
import {
  createKafkaJsServerSinkFromConfig,
  JsonConverter,
  KafkaJsSourceRecordWriter,
  MemorySourceOffsetStore,
  RetriableConnectError,
  SourceRecord,
  SourceWorker,
  TransformationChain,
} from '../dist/index.js';

function record(position, value = `v${position}`) {
  return new SourceRecord({
    sourcePartition: { server: 'source' }, sourceOffset: { position }, topic: 'changes', key: position, value,
  });
}

function connectorFor(task) {
  return {
    version: () => 'test', start() {}, stop() {}, taskConfigs: () => [{}], taskFactory: () => ({ create: () => task }),
  };
}

function taskFor(...polls) {
  return {
    polls: 0,
    start() {}, stop() {},
    async poll() {
      this.polls += 1;
      const next = polls.shift();
      if (next instanceof Error) throw next;
      return next ?? null;
    },
    isFinished: () => polls.length === 0,
  };
}

function failingConverter(rejects) {
  return {
    configure() {}, close() {},
    fromConnectData(_topic, _schema, value) {
      const error = rejects(value);
      if (error) throw error;
      return value === null ? null : Buffer.from(String(value));
    },
    toConnectData: () => ({ schema: null, value: null }),
  };
}

function kafkaWriter(options) {
  const writer = new KafkaJsSourceRecordWriter({ kafka: { brokers: ['127.0.0.1:1'] }, ...options });
  const sent = [];
  writer.producer = {
    async connect() {}, async disconnect() {},
    async sendBatch({ topicMessages }) {
      sent.push(...topicMessages.flatMap(({ messages }) => messages.map(({ value }) => value.toString())));
      return acknowledge(writer, { topicMessages });
    },
  };
  return { writer, sent };
}

test('a poll that fails with a retriable error is repeated instead of failing the task', async () => {
  const states = [];
  const writes = [];
  const task = taskFor(new RetriableConnectError('database is restarting'), [record(1)]);
  const offsets = new MemorySourceOffsetStore();
  await new SourceWorker({
    connector: connectorFor(task), config: {}, offsets, idlePollIntervalMs: 1,
    writer: { async writeBatch(batch) { writes.push(...batch.map(({ value }) => value)); } },
    onTaskStateChange: ({ state }) => states.push(state),
  }).run();
  assert.deepEqual(writes, ['v1']);
  assert.deepEqual(states, ['STARTING', 'RUNNING', 'STOPPED']);
  assert.deepEqual(await offsets.getOffset({ server: 'source' }), { position: 1 });
  await offsets.close();
});

test('errors.tolerance=all skips and reports source records that cannot be converted', async () => {
  const reports = [];
  const { writer, sent } = kafkaWriter({
    keyConverter: new JsonConverter({ schemasEnable: false }),
    valueConverter: failingConverter((value) => (value === 'bad' ? new Error('cannot convert') : undefined)),
  });
  const offsets = new MemorySourceOffsetStore();
  const bad = record(2, 'bad');
  await new SourceWorker({
    connector: connectorFor(taskFor([record(1), bad, record(3)])), offsets, writer, idlePollIntervalMs: 1,
    config: { name: 'source', 'errors.tolerance': 'all', 'errors.log.enable': 'true' },
    errorReporter: { report(failure) { reports.push(failure); } },
  }).run();
  assert.deepEqual(sent, ['v1', 'v3']);
  assert.deepEqual(await offsets.getOffset({ server: 'source' }), { position: 3 });
  assert.equal(reports.length, 1);
  assert.equal(reports[0].stage, 'VALUE_CONVERTER');
  assert.equal(reports[0].record, bad);
  await offsets.close();
});

test('errors.retry.timeout covers a converter whose registry is briefly unavailable', async () => {
  let attempts = 0;
  const { writer, sent } = kafkaWriter({
    keyConverter: new JsonConverter({ schemasEnable: false }),
    valueConverter: failingConverter(() => (attempts++ === 0 ? new RetriableConnectError('registry is down') : undefined)),
  });
  const offsets = new MemorySourceOffsetStore();
  await new SourceWorker({
    connector: connectorFor(taskFor([record(1)])), offsets, writer, idlePollIntervalMs: 1,
    config: { 'errors.retry.timeout': '5000', 'errors.retry.delay.max.ms': '1' },
  }).run();
  assert.deepEqual(sent, ['v1']);
  await offsets.close();
});

test('without error handling a source record that cannot be converted fails the task and keeps its offset', async () => {
  const { writer, sent } = kafkaWriter({
    keyConverter: new JsonConverter({ schemasEnable: false }), valueConverter: failingConverter(() => new Error('cannot convert')),
  });
  const offsets = new MemorySourceOffsetStore();
  await assert.rejects(new SourceWorker({
    connector: connectorFor(taskFor([record(1)])), offsets, writer, config: {}, idlePollIntervalMs: 1,
  }).run(), /cannot convert/);
  assert.deepEqual(sent, []);
  assert.equal(await offsets.getOffset({ server: 'source' }), null);
  await offsets.close();
});

test('stopping during a transformation retry neither reports nor skips the record', async () => {
  const reports = [];
  const failed = Promise.withResolvers();
  const offsets = new MemorySourceOffsetStore();
  const worker = new SourceWorker({
    connector: connectorFor(taskFor([record(1)], null)), offsets, writer: { async writeBatch() {} },
    config: {
      'errors.tolerance': 'all', 'errors.log.enable': 'true', 'errors.retry.timeout': '-1', 'errors.retry.delay.max.ms': '60000',
    },
    transformations: new TransformationChain([{
      configure() {}, close() {}, apply() { failed.resolve(); throw new RetriableConnectError('lookup is down'); },
    }]),
    errorReporter: { report(failure) { reports.push(failure); } },
  });
  const run = worker.run();
  await failed.promise;
  await delay(5);
  await worker.stop();
  await run;
  assert.deepEqual(reports, []);
  assert.equal(await offsets.getOffset({ server: 'source' }), null);
  await offsets.close();
});

test('the Kafka sink waits for all replicas unless the producer settings say otherwise', async () => {
  const options = (extra) => createKafkaJsServerSinkFromConfig({
    'debezium.sink.kafka.producer.bootstrap.servers': '127.0.0.1:1', ...extra,
  }).options;
  assert.equal(options({}).send.acks, -1);
  assert.equal(options({}).producer.idempotent, true);
  const relaxed = options({ 'debezium.sink.kafka.producer.acks': '1' });
  assert.equal(relaxed.send.acks, 1);
  assert.equal(relaxed.producer.idempotent, false);
  assert.equal(options({ 'debezium.sink.kafka.producer.retries': '0' }).producer.idempotent, false);
});

test('the source worker keeps running after a signal that a task cannot carry out', async () => {
  const warnings = [];
  const listener = (warning) => { if (warning.code === 'DEBEZIUM_SIGNAL_IGNORED') warnings.push(warning.message); };
  process.on('warning', listener);
  const handled = [];
  let finished = false;
  const worker = new SourceWorker({
    connector: connectorFor({
      start() {}, stop() {}, poll: async () => null, isFinished: () => finished,
      async handleSignal(signal) {
        handled.push(signal.id);
        if (signal.id === 'bad') throw new Error('no such table');
        finished = true;
      },
    }),
    config: {}, offsets: new MemorySourceOffsetStore(), writer: { async writeBatch() {} }, idlePollIntervalMs: 1,
  });
  try {
    const running = worker.run();
    worker.signalChannel.signal({ id: 'bad', type: 'custom', data: '' });
    worker.signalChannel.signal({ id: 'good', type: 'custom', data: '' });
    await running;
    await delay(1);
  } finally {
    process.off('warning', listener);
  }
  assert.deepEqual(handled, ['bad', 'good']);
  assert.deepEqual(warnings, ["Ignored signal 'bad' of type 'custom': no such table"]);
});
