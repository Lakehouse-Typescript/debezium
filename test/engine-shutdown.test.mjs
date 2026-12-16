import assert from 'node:assert/strict';
import test from 'node:test';
import { DebeziumEngine, MemorySourceOffsetStore, SourceRecord } from '../dist/index.js';

function connectorFor(records) {
  let polled = false;
  const task = {
    start() {},
    async poll() {
      if (polled) return null;
      polled = true;
      return records;
    },
    isFinished: () => polled,
    stop() {},
  };
  return {
    version: () => 'test', start() {}, stop() {},
    taskConfigs: () => [{}], taskFactory: () => ({ create: () => task }),
  };
}

for (const [phase, order, expected] of [
  ['before', 'ORDERED', [1]],
  ['after', 'ORDERED', [1, 2]],
  ['before', 'UNORDERED', [1]],
  ['after', 'UNORDERED', [1, 2]],
]) {
  test(`stops ${order.toLowerCase()} processing ${phase} a matching record`, async () => {
    const records = [1, 2, 3].map((position) => new SourceRecord({
      sourcePartition: { server: 'source' }, sourceOffset: { position }, value: { position },
    }));
    const offsets = new MemorySourceOffsetStore();
    const received = [];
    const engine = DebeziumEngine.builder({
      connector: connectorFor(records), offsets,
      config: { 'record.processing.order': order, 'record.processing.threads': '1', 'offset.commit.policy': 'always' },
      shutdown: { [phase]: (context) => context.record().value.position === 2 },
    }).notifying((record) => { received.push(record.value.position); }).build();

    await engine.run();
    assert.deepEqual(received, expected);
    assert.deepEqual(await offsets.getOffset({ server: 'source' }), { position: expected.at(-1) });
    await offsets.close();
  });
}

for (const phase of ['before', 'after']) {
  test(`waits for in-flight unordered records when stopping ${phase} a match`, async () => {
    const records = [1, 2, 3].map((position) => new SourceRecord({
      sourcePartition: { server: 'source' }, sourceOffset: { position }, value: { position },
    }));
    const offsets = new MemorySourceOffsetStore();
    const received = [];
    let release;
    const firstFinished = new Promise((resolve) => { release = resolve; });
    const engine = DebeziumEngine.builder({
      connector: connectorFor(records), offsets,
      config: { 'record.processing.order': 'UNORDERED', 'record.processing.threads': '2', 'offset.commit.policy': 'always' },
      shutdown: {
        [phase]: (context) => {
          if (context.record().value.position !== 2) return false;
          release();
          return true;
        },
      },
    }).notifying(async (record) => {
      const position = record.value.position;
      if (position === 1) await firstFinished;
      received.push(position);
    }).build();

    await engine.run();
    assert.deepEqual(received.sort(), phase === 'before' ? [1] : [1, 2]);
    assert.deepEqual(await offsets.getOffset({ server: 'source' }), { position: phase === 'before' ? 1 : 2 });
    await offsets.close();
  });
}

test('delivers records before a batch-consumer shutdown without committing the match', async () => {
  const records = [1, 2, 3].map((position) => new SourceRecord({
    sourcePartition: { server: 'source' }, sourceOffset: { position }, value: { position },
  }));
  const offsets = new MemorySourceOffsetStore();
  const received = [];
  const engine = DebeziumEngine.builder({
    connector: connectorFor(records), offsets, config: { 'offset.commit.policy': 'always' },
    shutdown: { before: (context) => context.record().value.position === 2 },
  }).notifying({
    handleBatch(batch, committer) {
      for (const record of batch) {
        received.push(record.value.position);
        committer.markProcessed(record);
      }
      committer.markBatchFinished();
    },
  }).build();

  await engine.run();
  assert.deepEqual(received, [1]);
  assert.deepEqual(await offsets.getOffset({ server: 'source' }), { position: 1 });
  await offsets.close();
});
