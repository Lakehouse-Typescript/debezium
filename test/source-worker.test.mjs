import assert from 'node:assert/strict';
import test from 'node:test';
import {
  MemorySourceOffsetStore,
  SourceRecord,
  SourceRecordWriterError,
  SourceWorker,
  TransformationChain,
} from '../dist/index.js';

function record(position, server = 'source') {
  return new SourceRecord({
    sourcePartition: { server },
    sourceOffset: { position },
    topic: 'changes',
    value: { position },
  });
}

function connectorFor(tasks) {
  let next = 0;
  return {
    version: () => 'test',
    start() {},
    stop() {},
    taskConfigs: () => tasks.map(() => ({})),
    taskFactory: () => ({ create: () => tasks[next++] }),
  };
}

function batchTask(records, { requireFullBatch = false } = {}) {
  let polled = false;
  const processed = [];
  const commits = [];
  return {
    processed,
    commits,
    start() {},
    async poll() {
      if (polled) return null;
      polled = true;
      return records;
    },
    isFinished: () => polled,
    commitRecord(value) { processed.push(value); },
    commit() {
      if (requireFullBatch) assert.deepEqual(processed, records);
      commits.push([...processed]);
    },
    stop() {},
  };
}

test('commits a polled batch after all of its size-limited writes', async () => {
  const records = [1, 2, 3, 4, 5].map((position) => record(position));
  const task = batchTask(records, { requireFullBatch: true });
  const offsets = new MemorySourceOffsetStore();
  const writes = [];
  const worker = new SourceWorker({
    connector: connectorFor([task]),
    config: { 'max.batch.size': '2' },
    offsets,
    writer: { async writeBatch(batch) { writes.push([...batch]); } },
  });

  await worker.run();
  assert.deepEqual(writes.map((batch) => batch.length), [2, 2, 1]);
  assert.deepEqual(task.commits, [records]);
  assert.deepEqual(await offsets.getOffset({ server: 'source' }), { position: 5 });
  await offsets.close();
});

test('keeps a failed task in the failed state after shutdown', async () => {
  const failure = new Error('poll failed');
  const states = [];
  const lifecycle = [];
  const task = { start() {}, async poll() { throw failure; }, stop() {} };
  const offsets = new MemorySourceOffsetStore();
  const worker = new SourceWorker({
    connector: connectorFor([task]), config: {}, offsets,
    writer: { async writeBatch() {} },
    onTaskStateChange: (change) => states.push(change),
    onPollingStarted: () => lifecycle.push('started'),
    onPollingStopped: () => lifecycle.push('stopped'),
  });

  await assert.rejects(worker.run(), failure);
  assert.deepEqual(states.map(({ state }) => state), ['STARTING', 'RUNNING', 'FAILED']);
  assert.equal(states.at(-1).error, failure);
  assert.deepEqual(lifecycle, ['started', 'stopped']);
  await offsets.close();
});

test('commits only the acknowledged prefix of each partition after a writer failure', async () => {
  const records = [record(1, 'a'), record(2, 'a'), record(1, 'b'), record(3, 'a'), record(2, 'b')];
  const task = batchTask(records);
  const offsets = new MemorySourceOffsetStore();
  const failure = new Error('write failed');
  const worker = new SourceWorker({
    connector: connectorFor([task]), config: {}, offsets,
    writer: {
      async writeBatch() {
        throw new SourceRecordWriterError([0, 2, 3, 4].map((index) => ({ record: records[index] })), failure);
      },
    },
  });

  await assert.rejects(worker.run(), failure);
  assert.deepEqual(task.processed, [records[0], records[2], records[4]]);
  assert.deepEqual(await offsets.getOffset({ server: 'a' }), { position: 1 });
  assert.deepEqual(await offsets.getOffset({ server: 'b' }), { position: 2 });
  assert.equal(task.commits.length, 0);
  await offsets.close();
});

test('keeps the remaining polled records when a later write fails', async () => {
  const records = [record(1, 'a'), record(1, 'b'), record(2, 'a'), record(2, 'b'), record(3, 'a'), record(3, 'b')];
  const task = batchTask(records);
  const offsets = new MemorySourceOffsetStore();
  const failure = new Error('second write failed');
  const writes = [];
  const worker = new SourceWorker({
    connector: connectorFor([task]), config: { 'max.batch.size': '2' }, offsets,
    writer: {
      async writeBatch(batch) {
        writes.push([...batch]);
        if (writes.length === 2) throw new SourceRecordWriterError([{ record: batch[0] }], failure);
      },
    },
  });

  await assert.rejects(worker.run(), failure);
  assert.deepEqual(writes, [records.slice(0, 2), records.slice(2, 4)]);
  assert.deepEqual(task.processed, [records[0], records[1], records[2]]);
  assert.deepEqual(await offsets.getOffset({ server: 'a' }), { position: 2 });
  assert.deepEqual(await offsets.getOffset({ server: 'b' }), { position: 1 });
  assert.equal(task.commits.length, 0);
  await offsets.close();
});

test('closes transformations when stopped before the worker starts', async () => {
  let closed = 0;
  const transformations = new TransformationChain([{
    configure() {},
    apply: (value) => value,
    close() { closed++; },
  }]);
  const offsets = new MemorySourceOffsetStore();
  const worker = new SourceWorker({
    connector: connectorFor([]), config: {}, offsets, transformations,
    writer: { async writeBatch() {} },
  });

  await worker.stop();
  await worker.stop();
  assert.equal(closed, 1);
  await offsets.close();
});

test('waits for other polls to settle before closing the writer after a failure', async () => {
  const events = [];
  let peerStarted;
  const peerReady = new Promise((resolve) => { peerStarted = resolve; });
  const failure = new Error('task failed');
  let peerSignal;
  const failing = {
    start() {},
    async poll() { await peerReady; throw failure; },
    stop() {},
  };
  const peer = {
    start(_config, context) { peerSignal = context.signal; },
    async poll() {
      peerStarted();
      await new Promise((resolve) => peerSignal.addEventListener('abort', resolve, { once: true }));
      await new Promise((resolve) => setImmediate(resolve));
      events.push('poll ended');
      return null;
    },
    stop() {},
  };
  const offsets = new MemorySourceOffsetStore();
  const worker = new SourceWorker({
    connector: connectorFor([failing, peer]), config: {}, offsets, maxTasks: 2,
    writer: { async writeBatch() {}, close() { events.push('writer closed'); } },
  });

  await assert.rejects(worker.run(), failure);
  assert.deepEqual(events, ['poll ended', 'writer closed']);
  await offsets.close();
});

test('closes resources when connector validation fails', async () => {
  const events = [];
  const offsets = new MemorySourceOffsetStore();
  const connector = { ...connectorFor([]), validate: () => [{ name: 'invalid', message: 'invalid' }] };
  const worker = new SourceWorker({
    connector, config: {}, offsets,
    transformations: new TransformationChain([{
      configure() {}, apply: (value) => value, close() { events.push('transform closed'); },
    }]),
    writer: { async writeBatch() {}, close() { events.push('writer closed'); } },
  });

  await assert.rejects(worker.run(), /invalid/);
  assert.deepEqual(events, ['transform closed', 'writer closed']);
  await offsets.close();
});

test('concurrent transformation closes wait for the same cleanup and error', async () => {
  let release;
  let calls = 0;
  const gate = new Promise((resolve) => { release = resolve; });
  const failure = new Error('close failed');
  const chain = new TransformationChain([{
    configure() {}, apply: (value) => value,
    async close() { calls++; await gate; throw failure; },
  }]);
  const first = chain.close();
  const second = chain.close();
  assert.equal(first, second);
  release();
  const results = await Promise.allSettled([first, second]);
  assert.equal(calls, 1);
  assert.equal(results[0].status, 'rejected');
  assert.equal(results[0].reason.errors[0], failure);
  assert.equal(results[1].reason, results[0].reason);
});
