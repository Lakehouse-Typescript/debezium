import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';

const require = createRequire(import.meta.url);
const manifest = require('debezium/package.json');
for (const [name, metadata] of Object.entries(manifest.peerDependenciesMeta)) {
  if (!metadata.optional || name.startsWith('@types/')) continue;
  assert.throws(() => require.resolve(name), { code: 'MODULE_NOT_FOUND' }, `${name} was installed unexpectedly`);
}
for (const entry of Object.keys(manifest.exports)) {
  if (entry === './package.json') continue;
  await import(entry === '.' ? 'debezium' : 'debezium' + entry.slice(1));
}

const { MemorySourceOffsetStore, SourceWorker } = await import('debezium');
const { SqliteSourceConnector } = await import('debezium/sqlite');
const { DebeziumEngine } = await import('debezium/engine');
const { IcebergServerSink } = await import('debezium/server');
const sink = new IcebergServerSink({ location: './orders', topic: 'app.orders', keys: ['id'] });
await assert.rejects(sink.start(), /Install iceberg-typescript to use this connector/);
await sink.close();
const { SqlServerConnection } = await import('debezium/sqlserver');
assert.equal(typeof DebeziumEngine.builder, 'function');
assert.throws(() => new SqlServerConnection('app', {}), /Install mssql to use this connector/u);

const directory = await mkdtemp(join(tmpdir(), 'debezium-packed-sqlite-'));
const path = join(directory, 'source.db');
const offsets = new MemorySourceOffsetStore();
try {
  const database = new DatabaseSync(path);
  database.exec("CREATE TABLE orders (id INTEGER PRIMARY KEY, name TEXT); INSERT INTO orders VALUES (1, 'one');");
  database.close();
  const records = [];
  const worker = new SourceWorker({
    connector: new SqliteSourceConnector({ databaseFilePath: path, topicPrefix: 'packed', snapshotMode: 'initial_only' }),
    config: {}, offsets,
    writer: { async writeBatch(batch) { records.push(...batch); } },
  });
  await worker.run();
  assert.ok(records.some((record) => record.valueSchema?.field('op') !== undefined && record.value?.get('op') === 'r'));
} finally {
  await offsets.close();
  await rm(directory, { recursive: true, force: true });
}
process.stdout.write('Packed entry points and SQLite snapshot passed without optional clients.\n');
