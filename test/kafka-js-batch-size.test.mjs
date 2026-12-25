import { acknowledge } from './fixtures/kafka-receipts.mjs';
import assert from 'node:assert/strict';
import test from 'node:test';
import { SourceRecord } from '../dist/connect/record.js';
import { KafkaProducerInterceptorRegistry } from '../dist/connect/producer-interceptor.js';
import { createKafkaJsServerSinkFromConfig, KafkaJsServerSink } from '../dist/server/kafka-js-sink.js';

function record(id, value) {
  return new SourceRecord({ sourcePartition: { server: 'test' }, sourceOffset: { id }, topic: 'events', key: id, value });
}

function makeSink(options = {}) {
  const converter = {
    configure() {},
    fromConnectData(_topic, _schema, value) { return value === null ? null : Buffer.from(String(value)); },
    toConnectData() { return { schema: null, value: null }; },
    close() {},
  };
  const sink = new KafkaJsServerSink({
    kafka: { brokers: ['localhost:9092'] }, keyConverter: converter, valueConverter: converter, ...options,
  });
  const sent = [];
  sink.producer = {
    async connect() {},
    async disconnect() {},
    async sendBatch(batch) { sent.push(batch); return acknowledge(sink, batch); },
  };
  return { sink, sent };
}

test('default batch limit splits a large snapshot and acknowledges after delivery', async () => {
  const { sink, sent } = makeSink();
  const records = Array.from({ length: 2000 }, (_, id) => record(id, 'x'.repeat(1024)));
  const acknowledged = [];
  await sink.start();
  await sink.writeBatch(records, (entry) => acknowledged.push(entry));
  assert.ok(sent.length > 1);
  assert.equal(sent.flatMap((batch) => batch.topicMessages.flatMap((topic) => topic.messages)).length, records.length);
  assert.deepEqual(acknowledged, records);
  await sink.close();
});

test('counts UTF-8 and interceptor headers, and reports partial send failures', async () => {
  const acknowledgements = [];
  const registry = new KafkaProducerInterceptorRegistry().register('test', () => ({
    onSend(entry) {
      return { topic: 'routed', message: { ...entry.message, headers: { tag: ['é'.repeat(20), 'value'] } } };
    },
    onAcknowledgement(entry, error) { acknowledgements.push([entry.message.key.toString(), error]); },
  }));
  const { sink, sent } = makeSink({ maxBatchBytes: 620, producerInterceptorClasses: ['test'], producerInterceptorRegistry: registry });
  const failure = new Error('delivery failed');
  sink.producer.sendBatch = async (batch) => {
    sent.push(batch);
    if (sent.length === 2) throw failure;
    return acknowledge(sink, batch);
  };
  const sourceAcknowledgements = [];
  await sink.start();
  await assert.rejects(sink.writeBatch([1, 2, 3].map((id) => record(id, 'é'.repeat(120))),
    (entry) => sourceAcknowledgements.push(entry)), /delivery failed/);
  assert.equal(sent.length, 2);
  assert.ok(sent.every((batch) => batch.topicMessages[0].topic === 'routed' && batch.topicMessages[0].messages.length === 1));
  assert.deepEqual(acknowledgements, [['1', undefined], ['2', failure], ['3', failure]]);
  assert.deepEqual(sourceAcknowledgements, []);
  await sink.close();
});

test('a single oversized record is sent separately', async () => {
  const { sink, sent } = makeSink({ maxBatchBytes: 300 });
  await sink.start();
  await sink.writeBatch([record(1, 'large'.repeat(100)), record(2, 'small')]);
  assert.deepEqual(sent.map((batch) => batch.topicMessages[0].messages.length), [1, 1]);
  await sink.close();
});

test('batch limits must be positive safe integers', () => {
  assert.throws(() => makeSink({ maxBatchBytes: 0 }), /positive safe integer/);
  assert.throws(() => createKafkaJsServerSinkFromConfig({
    'debezium.sink.kafka.producer.bootstrap.servers': 'localhost:9092',
    'debezium.sink.kafka.batch.max.bytes': '-1',
  }), /positive safe integer/);
});
