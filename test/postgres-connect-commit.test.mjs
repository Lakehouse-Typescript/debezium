import assert from 'node:assert/strict';
import test from 'node:test';
import { MemoryOffsetStore, PostgresSourceConnector, SourceRecord } from '../dist/index.js';

test('PostgreSQL Connect commits only records from the active batch once', async () => {
  const source = new PostgresSourceConnector({
    connection: { database: 'app' }, slotName: 'slot', publicationName: 'publication', topicPrefix: 'app',
  }, new MemoryOffsetStore());
  const change = id => ({ topic: 'app.public.items', key: { id }, value: null });
  source.postgres.run = async () => {
    await source.records.writeBatch([change(1), change(2), change(3)], { sourceOffset: { lsn: '0/1' } });
    await source.records.writeBatch([change(4)], { sourceOffset: { lsn: '0/2' } });
  };
  const task = source.taskFactory().create();
  const errors = [];
  await task.start({}, {
    offsets: { async getOffset() { return null; } },
    signal: new AbortController().signal,
    raiseError(error) { errors.push(error); },
  });
  try {
    const first = await task.poll();
    const foreign = new SourceRecord({ sourcePartition: {}, sourceOffset: {} });
    assert.throws(() => task.commitRecord(foreign), /outside the active batch/);
    assert.throws(() => task.commit(), /committed 0 of 3/);
    task.commitRecord(first[2]);
    assert.throws(() => task.commitRecord(first[2]), /more than once/);
    assert.throws(() => task.commit(), /committed 1 of 3/);
    task.commitRecord(first[0]);
    task.commitRecord(first[1]);
    task.commit();

    const second = await task.poll();
    assert.throws(() => task.commitRecord(first[0]), /outside the active batch/);
    task.commitRecord(second[0]);
    task.commit();
    assert.throws(() => task.commitRecord(second[0]), /outside the active batch/);
    assert.throws(() => task.commit(), /no active record batch/);
  } finally {
    await task.stop();
  }
  assert.deepEqual(errors, []);
});
