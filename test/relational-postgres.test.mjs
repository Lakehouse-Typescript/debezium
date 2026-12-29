import assert from 'node:assert/strict';
import test from 'node:test';
import { relationalChangeConsumer } from '../dist/index.js';
import { normalizePostgresOptions } from '../dist/postgres/config.js';
import { PostgresConnectRecordBuilder } from '../dist/postgres/connect-record.js';
import { EMPTY_POSTGRES_TYPE_MAPPINGS } from '../dist/postgres/pgoutput.js';
import { PgoutputRecordBuilder } from '../dist/postgres/records.js';

const topic = 'shop.public.orders';
const options = normalizePostgresOptions({
  connection: { database: 'shop' }, topicPrefix: 'shop', slotName: 'slot', publicationName: 'pub',
});

function change(tag, full = false) {
  const raw = new PgoutputRecordBuilder(options, null, new Map([['["public","orders"]', ['id']]]),
    EMPTY_POSTGRES_TYPE_MAPPINGS);
  const relation = {
    tag: 'relation', relationOid: 1, schema: 'public', name: 'orders',
    replicaIdentity: full ? 'full' : 'default', keyColumns: ['id'],
    columns: Object.entries({ id: 23, city: 25, qty: 23 }).map(([name, typeOid]) => ({
      name, flags: 0, typeOid, typeMod: -1, typeSchema: null, typeName: null, parser: value => value,
    })),
  };
  raw.describeRelation(relation, { typeMappings: EMPTY_POSTGRES_TYPE_MAPPINGS, columns: new Map([
    ['qty', { nativeType: 23, nativeTypeModifier: -1, optional: false, hasDefaultValue: false }],
  ]) });
  raw.process('0/10', { tag: 'begin', commitLsn: '0/20', commitTime: 0n, xid: 7 });
  raw.process('0/11', {
    tag, relation, key: full ? null : { id: 7 }, old: full ? { id: 7, city: null, qty: 0 } : null,
    new: tag === 'update' ? { id: 7, city: 'Oslo', qty: 1 } : null,
  });
  const { records } = raw.process('0/20', {
    tag: 'commit', flags: 0, commitLsn: '0/20', commitEndLsn: '0/21', commitTime: 0n,
  });
  return new PostgresConnectRecordBuilder(options).build(records[0], {}, null, []);
}

for (const tag of ['delete', 'update']) {
  test('PostgreSQL key-only ' + tag + ' distinguishes missing columns from real nulls and zeroes', async () => {
    const partial = change(tag);
    const complete = change(tag, true);
    const before = record => Object.fromEntries(record.value.get('before').entries());
    // Connect must fill required fields. The wire representations are deliberately identical.
    assert.deepEqual(before(partial), { id: 7, city: null, qty: 0 });
    assert.deepEqual(before(complete), before(partial));

    const calls = [];
    const committer = {
      markProcessed() { calls.push('processed'); },
      markBatchFinished() { calls.push('finished'); },
    };
    const consume = (records, columns) => relationalChangeConsumer({
      topic, columns, write(changes) { calls.push(changes.map(change => change.row)); },
    }).handleBatch(records, committer);
    for (const columns of [undefined, ['id', 'city'], ['qty']]) {
      await assert.rejects(consume([complete, partial], columns), /Unavailable column (city|qty) in before image/);
      assert.deepEqual(calls, []);
    }
    await consume([partial], ['id']);
    assert.deepEqual(calls, [tag === 'delete' ? [{ id: 7 }] : [{ id: 7 }, { id: 7 }], 'processed', 'finished']);
    calls.length = 0;
    await consume([complete]);
    assert.deepEqual(calls[0][0], before(complete));
    assert.deepEqual(calls.slice(1), ['processed', 'finished']);
  });
}
