import assert from 'node:assert/strict';
import { mkdtemp, readdir, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { DebeziumEngine, DebeziumServer, MemorySourceOffsetStore, SourceRecord } from '../dist/index.js';

const partition = { server: 'source' };

const engine = (options) => DebeziumEngine.builder(options).notifying(() => undefined).build();
const sink = { async writeBatch() {}, async close() {} };

/** Runs a connector that sends one record at the given position; returns the offset the connector was given. */
async function run(position, options, build = engine) {
  let saved, polled = false;
  const task = {
    async start(_config, context) { saved = await context.offsets.getOffset(partition); },
    async poll() {
      if (polled) return null;
      polled = true;
      return [new SourceRecord({ sourcePartition: partition, sourceOffset: { position }, value: { position } })];
    },
    isFinished: () => polled,
    stop() {},
  };
  const connector = {
    version: () => 'test', start() {}, stop() {}, taskConfigs: () => [{}], taskFactory: () => ({ create: () => task }),
  };
  await build({ connector, ...options }).run();
  return saved;
}

async function withFolder(t) {
  const folder = await mkdtemp(join(tmpdir(), 'debezium-engine-'));
  t.after(() => rm(folder, { recursive: true, force: true }));
  return folder;
}

for (const storage of ['org.apache.kafka.connect.storage.FileOffsetBackingStore', undefined]) {
  test(`the engine keeps its offsets in the configured file ${storage === undefined ? 'without' : 'with'} a storage class`, async (t) => {
    const folder = await withFolder(t);
    const config = {
      name: 'inventory', 'offset.storage.file.filename': join(folder, 'offsets.dat'),
      ...(storage === undefined ? {} : { 'offset.storage': storage }),
    };
    assert.equal(await run(1, { config }), null);
    assert.deepEqual(await run(2, { config }), { position: 1n });
    assert.equal(await run(3, { config: { ...config, name: 'other' } }), null);
    assert.deepEqual(await run(4, { config }), { position: 2n });
    assert.deepEqual(await readdir(folder), ['offsets.dat'], 'the lock is released');
    // A serialized Java map, as Debezium for Java writes it.
    assert.equal((await readFile(join(folder, 'offsets.dat'))).readUInt16BE(0), 0xaced);
  });
}

test('the server keeps its offsets in the configured file', async (t) => {
  const folder = await withFolder(t);
  const config = { name: 'inventory', 'offset.storage.file.filename': join(folder, 'offsets.dat') };
  assert.equal(await run(1, { config, sink }, (options) => new DebeziumServer(options)), null);
  assert.deepEqual(await run(2, { config, sink }, (options) => DebeziumServer.builder(options).build()), { position: 1n });
  assert.deepEqual(await readdir(folder), ['offsets.dat'], 'the lock is released');
});

test('an offset store given in code has priority over the configuration and stays open', async (t) => {
  const folder = await withFolder(t);
  const offsets = new MemorySourceOffsetStore();
  await run(1, { offsets, config: { name: 'inventory', 'offset.storage.file.filename': join(folder, 'offsets.dat') } });
  assert.deepEqual(await offsets.getOffset(partition), { position: 1 });
  assert.deepEqual(await readdir(folder), []);
});

test('the engine reports offset storage that it cannot use', async () => {
  await assert.rejects(run(1, { config: { 'offset.storage.file.filename': '/unused/offsets.dat' } }), /Set name to use offset\.storage/);
  await assert.rejects(run(1, { config: { name: 'inventory', 'offset.storage': 'com.example.Unknown' } }), /com\.example\.Unknown is not registered/);
});
