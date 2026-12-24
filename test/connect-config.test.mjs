import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { FieldValueMatches, FileConfigProvider, Schema, SourceRecord, Struct, TopicNameMatches } from '../dist/index.js';

test('predicates try every alternative of a pattern before they reject a name', () => {
  const schema = Schema.struct([{ name: 'status', schema: Schema.STRING_SCHEMA }]);
  const record = (text) => new SourceRecord({
    sourcePartition: {}, sourceOffset: {}, topic: text, valueSchema: schema, value: new Struct(schema).put('status', text),
  });
  for (const predicate of [
    new TopicNameMatches({ pattern: 'orders|orders_archive' }),
    new FieldValueMatches({ field: 'status', pattern: 'orders|orders_archive' }),
  ]) {
    assert.deepEqual(['orders', 'orders_archive', 'orders_other', 'my_orders'].map((text) => predicate.test(record(text))),
      [true, true, false, false]);
  }
  assert.equal(new FieldValueMatches({ field: 'status', pattern: 'orders', 'match.mode': 'partial' }).test(record('my_orders')), true);
  assert.throws(() => new TopicNameMatches({ pattern: 'a)|(b' }), /not a valid regular expression/);
});

test('a comment that ends with a backslash does not hide the next property', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'connect-config-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const path = join(directory, 'db.properties');
  await writeFile(path, '# stored in C:\\secrets\\\npassword=first\\\n  second\n');
  const provider = new FileConfigProvider();
  assert.deepEqual({ ...(await provider.get(path, ['password'])).values }, { password: 'firstsecond' });
});
