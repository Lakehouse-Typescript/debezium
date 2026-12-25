import { acknowledge } from './fixtures/kafka-receipts.mjs';
import assert from 'node:assert/strict';
import test from 'node:test';
import { SourceRecord } from '../dist/connect/record.js';
import { KafkaJsServerSink } from '../dist/server/kafka-js-sink.js';

function makeRecord(topic, key, value, options = {}) {
  return new SourceRecord({ sourcePartition: { server: 'test' }, sourceOffset: { id: key }, topic, key, value, ...options });
}

function makeConverter(overrides = {}) {
  return {
    configure() {},
    fromConnectData(_topic, _schema, value) {
      return value === null ? null : Buffer.from(String(value));
    },
    toConnectData() { return { schema: null, value: null }; },
    close() {},
    ...overrides,
  };
}

function makeSink(options = {}) {
  const sink = new KafkaJsServerSink({
    kafka: { brokers: ['localhost:9092'] },
    keyConverter: makeConverter(),
    valueConverter: makeConverter(),
    ...options,
  });
  const calls = [];
  sink.producer = {
    async connect() { calls.push('connect'); },
    async sendBatch(batch) { calls.push(batch); return acknowledge(sink, batch); },
    async disconnect() { calls.push('disconnect'); },
  };
  return { sink, calls };
}

test('synchronous records retain topic order and acknowledge after delivery', async () => {
  const { sink, calls } = makeSink();
  const records = [
    makeRecord('a', '1', 'first', { kafkaPartition: 2, timestamp: 123 }),
    makeRecord('b', '2', null),
    makeRecord('a', '3', 'third'),
  ];
  await sink.start();
  await sink.writeBatch(records, (record) => calls.push(record));
  assert.deepEqual(calls[1], {
    acks: -1,
    topicMessages: [
      { topic: 'a', messages: [
        { key: Buffer.from('1'), value: Buffer.from('first'), partition: 2, timestamp: '123' },
        { key: Buffer.from('3'), value: Buffer.from('third') },
      ] },
      { topic: 'b', messages: [{ key: Buffer.from('2'), value: null }] },
    ],
  });
  assert.deepEqual(calls.slice(2), records);
  await sink.close();
  assert.equal(calls.at(-1), 'disconnect');
});

test('asynchronous converters and headers use the ordered conversion path', async () => {
  const converted = [];
  const { sink, calls } = makeSink({
    valueConverter: makeConverter({
      fromConnectData() { throw new Error('synchronous conversion should not be used'); },
      async fromConnectDataAsync(topic, _schema, value) {
        await Promise.resolve();
        converted.push([topic, value]);
        return Buffer.from(`async:${value}`);
      },
    }),
    headerConverter: {
      async fromConnectHeaderAsync(_topic, _key, _schema, value) { return Buffer.from(`header:${value}`); },
      fromConnectHeader() { throw new Error('synchronous header conversion should not be used'); },
      toConnectHeader() { return { schema: null, value: null }; },
    },
  });
  await sink.start();
  await sink.writeBatch([
    makeRecord('a', '1', 'one', { headers: [{ key: 'tag', value: 'x' }] }),
    makeRecord('a', '2', 'two'),
  ]);
  assert.deepEqual(converted, [['a', 'one'], ['a', 'two']]);
  assert.deepEqual(calls[1].topicMessages[0].messages, [
    { key: Buffer.from('1'), value: Buffer.from('async:one'), headers: { tag: Buffer.from('header:x') } },
    { key: Buffer.from('2'), value: Buffer.from('async:two') },
  ].map((message) => message.headers ? { ...message, headers: Object.assign(Object.create(null), message.headers) } : message));
  await sink.close();
});

test('failed delivery never acknowledges records', async () => {
  const { sink } = makeSink();
  sink.producer.sendBatch = async () => { throw new Error('delivery failed'); };
  await sink.start();
  let acknowledged = false;
  await assert.rejects(sink.writeBatch([makeRecord('a', '1', 'one')], () => { acknowledged = true; }), /delivery failed/);
  assert.equal(acknowledged, false);
  await sink.close();
});

test('partial KafkaJS receipts block every source acknowledgement', async () => {
  const records = Array.from({ length: 16 }, (_, kafkaPartition) =>
    makeRecord('orders', String(kafkaPartition), 'value', { kafkaPartition }));
  for (const response of [
    [],
    records.slice(0, 10).map(({ kafkaPartition }) => ({ topicName: 'orders', partition: kafkaPartition, errorCode: 0 })),
    records.map(({ kafkaPartition }) => ({ topicName: 'orders', partition: kafkaPartition, errorCode: kafkaPartition === 1 ? 6 : 0 })),
    records.map(({ kafkaPartition }) => ({ topicName: 'other', partition: kafkaPartition, errorCode: 0 })),
  ]) {
    const { sink } = makeSink();
    const acknowledged = [];
    sink.producer.sendBatch = async () => response;
    await sink.start();
    await assert.rejects(sink.writeBatch(records, record => acknowledged.push(record)), /Kafka.*receipt/i);
    assert.deepEqual(acknowledged, []);
    await sink.close();
  }
});
