import assert from 'node:assert/strict';
import test from 'node:test';
import { CockroachDbSourceConnector } from '../dist/cockroachdb/source-connector.js';
import { buildCockroachTableSchemas } from '../dist/cockroachdb/records.js';

function createTask() {
  const connector = new CockroachDbSourceConnector({
    connection: { database: 'app' }, topicPrefix: 'test', sinkType: 'sinkless',
  });
  const task = connector.taskFactory().create();
  const table = {
    database: 'app', schema: 'public', table: 'items', primaryKey: ['id'],
    columns: [
      { name: 'id', typeName: 'INT4', nullable: false },
      { name: 'name', typeName: 'STRING', nullable: true },
    ],
  };
  task.tables.set('app.public.items', buildCockroachTableSchemas(table));
  return task;
}

test('CockroachDB keeps distinct updates without a commit timestamp', async () => {
  const task = createTask();
  for (const name of ['first', 'second']) {
    await task.processMessage('[1]', JSON.stringify({ op: 'u', ts_ns: '123', after: { id: 1, name } }), null, null, 'items');
  }
  const records = await task.queue.take(new AbortController().signal);
  assert.deepEqual(records.map(record => record.value.get('after').get('name')), ['first', 'second']);
});

test('CockroachDB deduplicates a committed version and preserves embedded keys', async () => {
  const task = createTask();
  for (const updated of ['1700000000123456789.0000000001', '1700000000123456789.0000000001', '1700000001123456789.0000000001']) {
    await task.processMessage(null, JSON.stringify({ op: 'u', updated, key: { id: 1 }, after: { id: 1, name: 'item' } }), null, null, 'public.items');
  }
  const records = await task.queue.take(new AbortController().signal);
  assert.equal(records.length, 2);
  assert.equal(records[0].key.get('id'), 1);
  assert.equal(records[0].value.get('source').get('ts_ms'), 1700000000123n);
});

test('CockroachDB deduplicates repeated Kafka positions', async () => {
  const task = createTask();
  const position = { topic: 'test.app.public.items', partition: 0, offset: '42' };
  const value = JSON.stringify({ op: 'u', after: { id: 1, name: 'item' } });
  await task.processMessage('[1]', value, position, 'topic:0', 'app.public.items');
  await task.processMessage('[1]', value, position, 'topic:0', 'app.public.items');
  assert.equal((await task.queue.take(new AbortController().signal)).length, 1);
});
