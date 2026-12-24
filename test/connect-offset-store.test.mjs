import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { KafkaConnectFileSourceOffsetStore } from '../dist/connect/offset-store.js';
import { MemorySourceOffsetStore, RedisSourceOffsetStore } from '../dist/index.js';

test('an integer partition is found again after the offset file is reopened', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'connect-offsets-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const path = join(directory, 'connect.offsets');
  const partition = { shard: 1 };
  let store = await KafkaConnectFileSourceOffsetStore.open(path);
  let offsets = store.forConnector('source', async () => {});
  await offsets.commit(partition, { position: 5 });
  await store.close();

  store = await KafkaConnectFileSourceOffsetStore.open(path);
  offsets = store.forConnector('source', async () => {});
  assert.deepEqual({ ...await offsets.getOffset(partition) }, { position: 5n });
  await offsets.commit(partition, { position: 6 });
  assert.equal((await offsets.getOffsets()).length, 1);
  await store.close();
});

test('integers and other partition values keep separate identities', async () => {
  const offsets = new MemorySourceOffsetStore();
  await offsets.commitBatch([1, '1', 1.5, true].map((shard, position) => ({ partition: { shard }, offset: { position } })));
  assert.deepEqual(await offsets.getOffset({ shard: 1n }), { position: 0 });
  assert.deepEqual(await offsets.getOffset({ shard: '1' }), { position: 1 });
  assert.deepEqual(await offsets.getOffset({ shard: 1.5 }), { position: 2 });
  await offsets.close();
});

test('updates the Redis entry that Java Debezium wrote for the same partition', async () => {
  const javaField = '["source",{"server":"sql","database":"orders"}]';
  const hash = new Map([[javaField, '{"commit_lsn":"1"}']]);
  const client = {
    async connect() {}, destroy() {},
    async hGetAll() { return Object.fromEntries(hash); },
    async hSet(_key, entries) { for (const [field, value] of Object.entries(entries)) hash.set(field, value); },
    async waitForReplica() { return 1; },
  };
  const open = () => RedisSourceOffsetStore.open({ connectorName: 'source', client });
  const partition = { database: 'orders', server: 'sql' };
  let offsets = await open();
  assert.deepEqual({ ...await offsets.getOffset(partition) }, { commit_lsn: '1' });
  await offsets.commit(partition, { commit_lsn: '2' });
  await offsets.close();
  assert.deepEqual([...hash], [[javaField, '{"commit_lsn":"2"}']]);
  offsets = await open();
  assert.deepEqual({ ...await offsets.getOffset(partition) }, { commit_lsn: '2' });
  await offsets.close();
});
