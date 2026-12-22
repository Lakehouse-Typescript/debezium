import assert from 'node:assert/strict';
import test from 'node:test';
import { createBuiltInConnectorRegistry } from '../dist/index.js';
import { normalizePostgresOptions } from '../dist/postgres/config.js';
import { PgoutputRecordBuilder } from '../dist/postgres/records.js';

test('PostgreSQL supports larger transactions while retaining configurable limits', () => {
  const base = { connection: { database: 'app' }, slotName: 'slot', publicationName: 'pub', topicPrefix: 'app' };
  assert.equal(normalizePostgresOptions(base).maxTransactionEvents, 1_000_000);
  const builder = new PgoutputRecordBuilder(normalizePostgresOptions({ ...base, maxTransactionEvents: 1 }), null);
  builder.process('0/1', { tag: 'begin', xid: 1, commitLsn: '0/1', commitTime: 0n });
  const relation = { tag: 'relation', relationOid: 1, schema: 'public', name: 'items', replicaIdentity: 'default',
    keyColumns: ['id'], columns: [{ name: 'id', typeOid: 23, typeMod: -1, flags: 1 }] };
  builder.process('0/2', { tag: 'insert', relation, new: { id: 1 } });
  assert.throws(() => builder.process('0/3', { tag: 'insert', relation, new: { id: 2 } }), /maxTransactionEvents/);
});

test('PostgreSQL Connect accepts transaction event and byte limits', async () => {
  const config = { 'connector.class': 'postgres', 'database.hostname': 'localhost', 'database.user': 'user',
    'database.dbname': 'app', 'topic.prefix': 'app', 'slot.name': 'slot', 'publication.name': 'pub',
    'max.transaction.events': '100001', 'max.transaction.bytes': '12345678' };
  const { connector } = createBuiltInConnectorRegistry().create('postgres', config);
  await connector.start(config, {});
  try {
    assert.equal(connector.delegate.options.maxTransactionEvents, 100001);
    assert.equal(connector.delegate.options.maxTransactionBytes, 12345678);
  } finally {
    await connector.stop();
  }
});
