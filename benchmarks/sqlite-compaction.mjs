import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { pathToFileURL } from 'node:url';

// Build first. Set DEBEZIUM_BENCH_DIST to compare another build.
const { MemorySourceOffsetStore, SourceWorker, SqliteSourceConnector } = await import(
  process.env.DEBEZIUM_BENCH_DIST
    ? pathToFileURL(resolve(process.env.DEBEZIUM_BENCH_DIST, 'index.js')).href
    : new URL('../dist/index.js', import.meta.url).href);
const events = Number(process.env.DEBEZIUM_BENCH_EVENTS ?? 10_000);
const rounds = Number(process.env.DEBEZIUM_BENCH_ROUNDS ?? 3);
const sizes = (process.env.DEBEZIUM_BENCH_SIZES ?? '1,100,1000').split(',').map(Number);
assert.ok([events, rounds, ...sizes].every(n => Number.isSafeInteger(n) && n > 0));

async function run(batchSize) {
  const directory = await mkdtemp(join(tmpdir(), 'debezium-compaction-'));
  const path = join(directory, 'source.db');
  const db = new DatabaseSync(path);
  const offsets = new MemorySourceOffsetStore();
  const controller = new AbortController();
  const worker = (snapshotMode, writeBatch) => new SourceWorker({
    connector: new SqliteSourceConnector({
      databaseFilePath: path, topicPrefix: 'bench', snapshotMode,
      cdcLogBatchSize: batchSize, logCompactionThreshold: events,
    }),
    config: {}, offsets, writer: { writeBatch },
  });
  try {
    // Install the triggers and fill the log outside the timed replay.
    db.exec('CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)');
    await worker('initial_only', async () => {}).run();
    db.prepare(`
      WITH RECURSIVE ids(i) AS (VALUES (1) UNION ALL SELECT i + 1 FROM ids WHERE i < ?)
      INSERT INTO items SELECT i, 'item-' || i FROM ids
    `).run(events);
    let delivered = 0;
    const replay = worker('initial', async records => {
      for (const record of records) assert.equal(record.key.get('id'), BigInt(++delivered));
      if (delivered === events) setImmediate(() => controller.abort());
    });
    const cpu = process.cpuUsage();
    const start = performance.now();
    await replay.run({ signal: AbortSignal.any([controller.signal, AbortSignal.timeout(120_000)]) });
    const elapsedMs = performance.now() - start;
    const usage = process.cpuUsage(cpu);
    assert.equal(delivered, events);
    assert.equal((await offsets.getOffset({ server: 'bench' })).change_id, BigInt(events));
    const { log_table: log } = db.prepare('SELECT log_table FROM _debezium_cdc_capture_state').get();
    assert.equal(db.prepare('SELECT COUNT(*) AS n FROM "' + log + '"').get().n, 0);
    return {
      batchSize, events, elapsedMs: Math.round(elapsedMs), cpuMs: Math.round((usage.user + usage.system) / 1000),
      eventsPerSecond: Math.round(events * 1000 / elapsedMs),
    };
  } finally {
    controller.abort();
    await offsets.close();
    db.close();
    await rm(directory, { recursive: true, force: true });
  }
}

for (let round = 1; round <= rounds; round++) {
  for (const size of sizes) console.log(JSON.stringify({ round, ...await run(size) }));
}
