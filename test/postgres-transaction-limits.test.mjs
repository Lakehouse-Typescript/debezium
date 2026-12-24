import assert from 'node:assert/strict';
import test from 'node:test';
import { createBuiltInConnectorRegistry } from '../dist/index.js';
import { normalizePostgresOptions } from '../dist/postgres/config.js';
import { PgoutputRecordBuilder } from '../dist/postgres/records.js';

test('PostgreSQL supports larger transactions while retaining configurable limits', () => {
  const base = { connection: { database: 'app' }, slotName: 'slot', publicationName: 'pub', topicPrefix: 'app' };
  assert.equal(normalizePostgresOptions(base).maxTransactionEvents, null);
  const builder = new PgoutputRecordBuilder(normalizePostgresOptions({ ...base, maxTransactionEvents: 1 }), null);
  builder.process('0/1', { tag: 'begin', xid: 1, commitLsn: '0/1', commitTime: 0n });
  const relation = { tag: 'relation', relationOid: 1, schema: 'public', name: 'items', replicaIdentity: 'default',
    keyColumns: ['id'], columns: [{ name: 'id', typeOid: 23, typeMod: -1, flags: 1 }] };
  builder.process('0/2', { tag: 'insert', relation, new: { id: 1 } });
  assert.throws(() => builder.process('0/3', { tag: 'insert', relation, new: { id: 2 } }), /maxTransactionEvents/);
});

test('hands over a large PostgreSQL transaction in parts without a commit position', () => {
  const options = normalizePostgresOptions({ connection: { database: 'app' }, slotName: 'slot', publicationName: 'pub',
    topicPrefix: 'app', provideTransactionMetadata: true });
  const builder = new PgoutputRecordBuilder(options, null);
  const relation = { tag: 'relation', relationOid: 1, schema: 'public', name: 'items', replicaIdentity: 'default',
    keyColumns: ['id'], columns: [{ name: 'id', typeOid: 23, typeMod: -1, flags: 1 }, { name: 'data', typeOid: 25, typeMod: -1, flags: 0 }] };
  const actions = [], data = 'x'.repeat(1024 * 1024);
  const process = (message) => { const action = builder.process('0/2', message); if (action !== null) actions.push(action); };
  process({ tag: 'begin', xid: 1, commitLsn: '0/1', commitTime: 0n });
  for (let id = 0; id < 40; id++) process({ tag: 'insert', relation, new: { id, data } });
  assert.equal(actions.length, 2);
  assert.ok(actions.every((action) => action.committed === false && action.lsn === undefined));
  process({ tag: 'commit', flags: 0, commitLsn: '0/3', commitEndLsn: '0/4', commitTime: 0n });
  assert.equal(actions[2].lsn, '0/00000004');
  const values = actions.flatMap((action) => action.records.map((record) => record.value));
  assert.deepEqual(values.filter((value) => value.after).map((value) => [value.after.id, value.transaction.total_order]),
    Array.from({ length: 40 }, (_, id) => [id, id + 1]));
  assert.equal(values[0].status, 'BEGIN');
  assert.equal(values.at(-1).event_count, 40);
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
