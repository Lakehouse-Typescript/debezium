import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { MongoClient } from 'mongodb';
import { MongoDbSinkConnector, MongoDbSourceConnector, Schema, SinkRecord, SourceWorker, Struct } from '../dist/index.js';
import { StoredOffsetStore } from '../scripts/fixtures/stored-offsets.mjs';

const uri = process.env.DEBEZIUM_TEST_MONGODB_URI;

test('MongoDB snapshots, streams and writes keyed documents', { skip: !uri }, async () => {
  const database = 'dbz_test_' + randomBytes(6).toString('hex');
  const client = new MongoClient(uri);
  const offsets = new StoredOffsetStore();
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(new Error('Capture timed out')), 30_000);
  const records = [];
  let running;
  let task;
  let sink;
  async function until(check) {
    const deadline = Date.now() + 25_000;
    while (Date.now() < deadline) {
      controller.signal.throwIfAborted();
      if (await check()) return;
      await delay(25);
    }
    throw new Error('Timed out waiting for MongoDB capture');
  }
  const operation = (record) => record.value?.get('op');
  await client.connect();
  try {
    const collection = client.db(database).collection('items');
    await collection.insertOne({ _id: 'one', name: 'first' });
    const worker = new SourceWorker({
      connector: new MongoDbSourceConnector({
        connectionString: uri, topicPrefix: 'test', captureScope: 'collection',
        captureTarget: database + '.items', maxAwaitTimeMs: 100,
      }),
      config: { 'max.batch.size': '1' }, offsets,
      writer: { async writeBatch(batch) { records.push(...batch); } },
    });
    running = worker.run({ signal: controller.signal });
    void running.catch((error) => controller.abort(error));
    await until(async () => records.some((record) => operation(record) === 'r') &&
      (await offsets.getOffset({ server_id: 'test' }))?.initsync !== true);
    await collection.insertOne({ _id: 'two', name: 'second' });
    await until(() => records.some((record) => operation(record) === 'c'));
    assert.deepEqual(records.map(operation), ['r', 'c']);
    assert.match(records[1].value.get('after'), /second/);
    controller.abort();
    await running;
    running = undefined;

    sink = new MongoDbSinkConnector();
    sink.start({
      'mongodb.connection.string': uri, 'sink.database': database,
      'collection.name.format': 'target', 'batch.size': '1',
    }, {});
    task = sink.taskFactory().create();
    await task.start({}, {});
    const keySchema = Schema.struct([{ name: '_id', schema: Schema.STRING_SCHEMA }]);
    const valueSchema = Schema.struct([{ name: 'name', schema: Schema.STRING_SCHEMA }]);
    await task.put([new SinkRecord({
      topic: 'test.items', kafkaPartition: 0, kafkaOffset: 0n,
      keySchema, key: new Struct(keySchema).put('_id', 'one'),
      valueSchema, value: new Struct(valueSchema).put('name', 'written'),
    })]);
    await task.flush([]);
    assert.deepEqual(await client.db(database).collection('target').findOne({ _id: 'one' }),
      { _id: 'one', name: 'written' });
  } finally {
    clearTimeout(timeout);
    controller.abort();
    await running?.catch(() => undefined);
    await task?.stop();
    sink?.stop();
    try { await client.db(database).dropDatabase(); } finally {
      await client.close();
      await offsets.close();
    }
  }
});
