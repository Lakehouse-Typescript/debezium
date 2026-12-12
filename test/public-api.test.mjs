import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import {
  CheckpointError,
  ConfigurationError,
  FileOffsetStore,
  MemoryOffsetStore,
  SinkError,
  normalizePostgresOptions,
  stringifyJson,
} from '../dist/index.js';

const sourceIdentity = {
  host: 'localhost',
  port: 5432,
  database: 'app',
  slotName: 'app_slot',
  publicationName: 'app_publication',
  topicPrefix: 'app',
  snapshotMode: 'initial',
  tombstonesOnDelete: true,
  provideTransactionMetadata: false,
};

function checkpoint() {
  return {
    version: 1,
    identity: structuredClone(sourceIdentity),
    lsn: '0/16B6C50',
    snapshotCompleted: true,
  };
}

test('normalizes safe connector defaults', () => {
  const options = normalizePostgresOptions({
    connection: { database: 'app', port: 5432 },
    slotName: 'app_slot',
    publicationName: 'app_publication',
    topicPrefix: 'app',
  });

  assert.equal(options.snapshotMode, 'initial');
  assert.equal(options.snapshotIsolationMode, 'serializable');
  assert.equal(options.publicationAutoCreateMode, 'all-tables');
  assert.equal(options.pgoutputDataFormat, 'text');
  assert.equal(options.binaryHandlingMode, 'bytes');
  assert.equal(options.connection.port, 5432);
});

test('rejects unsafe or contradictory connector options', () => {
  assert.throws(() => normalizePostgresOptions({
    connection: { database: 'app', port: 5432 },
    slotName: 'app_slot',
    publicationName: 'app_publication',
    topicPrefix: 'app',
    snapshotIncludeCollectionList: ['public.orders'],
  }), ConfigurationError);

  assert.throws(() => normalizePostgresOptions({
    connection: { database: 'app', port: 5432 },
    slotName: 'app_slot',
    publicationName: 'app_publication',
    topicPrefix: 'app',
    snapshotMode: 'sometimes',
  }), ConfigurationError);
});

test('serializes BigInt, dates, and bytes as stable JSON values', () => {
  const encoded = stringifyJson({
    lsn: 9_007_199_254_740_993n,
    capturedAt: new Date('2024-01-02T03:04:05.006Z'),
    payload: new Uint8Array([0, 1, 2]),
    omitted: undefined,
  });

  assert.equal(encoded, '{"lsn":9007199254740993,"capturedAt":"2024-01-02T03:04:05.006Z","payload":"AAEC"}');
  assert.throws(() => {
    const circular = {};
    circular.self = circular;
    stringifyJson(circular);
  }, SinkError);
});

test('memory offset store keeps independent checkpoint copies', async () => {
  const store = new MemoryOffsetStore();
  const value = checkpoint();
  await store.save(value);
  value.identity.topicPrefix = 'mutated-after-save';

  const loaded = await store.load();
  assert.equal(loaded.identity.topicPrefix, 'app');
  loaded.identity.topicPrefix = 'mutated-after-load';
  assert.equal((await store.load()).identity.topicPrefix, 'app');
  await store.close();
});

test('file offset store persists checkpoints and enforces a single writer', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'debezium-typescript-'));
  const path = join(directory, 'offset.json');
  let store;
  let reopened;
  try {
    store = await FileOffsetStore.open(path);
    assert.equal(await store.load(), null);
    await store.save(checkpoint());
    assert.deepEqual(await store.load(), checkpoint());
    await assert.rejects(FileOffsetStore.open(path), /Could not acquire checkpoint lock/);
    await store.close();

    reopened = await FileOffsetStore.open(path);
    assert.deepEqual(await reopened.load(), checkpoint());
  } finally {
    await reopened?.close();
    await store?.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test('CLI help works without a database configuration', () => {
  const cli = fileURLToPath(new URL('../dist/bin/debezium-ts.js', import.meta.url));
  const result = spawnSync(process.execPath, [cli, '--help'], { encoding: 'utf8' });

  assert.equal(result.status, 0, result.stderr);
  assert.match(result.stdout, /^Usage: debezium-ts --config/);
});

test('invalid checkpoints are rejected with a public checkpoint error', async () => {
  const store = new MemoryOffsetStore();
  await assert.rejects(store.save({ version: 9 }), CheckpointError);
  await store.close();
});
