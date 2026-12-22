import assert from 'node:assert/strict';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

// Set DEBEZIUM_BENCH_DIST to compare a separately built version.
const implementation = await import(process.env.DEBEZIUM_BENCH_DIST
  ? pathToFileURL(resolve(process.env.DEBEZIUM_BENCH_DIST, 'index.js')).href
  : new URL('../dist/index.js', import.meta.url).href);
const sizes = (process.env.DEBEZIUM_BENCH_SIZES ?? '1000,10000,100000').split(',').map(Number);
const rounds = Number(process.env.DEBEZIUM_BENCH_ROUNDS ?? 3);
assert.ok(sizes.every(size => Number.isSafeInteger(size) && size > 0));
assert.ok(Number.isSafeInteger(rounds) && rounds > 0);

const source = new implementation.PostgresSourceConnector({
  connection: { database: 'app' }, slotName: 'slot', publicationName: 'publication', topicPrefix: 'app',
}, new implementation.MemoryOffsetStore());
const task = source.taskFactory().create();
const signal = new AbortController().signal;
try {
  for (let round = 1; round <= rounds; round++) {
    for (const size of sizes) {
      const changes = Array.from({ length: size }, (_, id) => ({
        topic: 'app.public.items', key: { id }, value: null,
      }));
      const writing = source.records.writeBatch(changes, { sourceOffset: { lsn: '0/1' } });
      const batch = await source.records.takeBatch(signal);
      assert.equal(batch.length, size);
      globalThis.gc?.();
      const cpu = process.cpuUsage(), start = performance.now();
      for (const record of batch) task.commitRecord(record);
      task.commit();
      await writing;
      const usage = process.cpuUsage(cpu);
      console.log(JSON.stringify({ round, size, cpuMs: (usage.user + usage.system) / 1000,
        elapsedMs: +(performance.now() - start).toFixed(2) }));
    }
  }
} finally {
  await source.stop();
}
