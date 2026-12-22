import assert from 'node:assert/strict';
import { jsonByteLength } from '../dist/core/json-size.js';
import { stringifyJson } from '../dist/core/sink.js';

const count = Number(process.env.DEBEZIUM_BENCH_COUNT ?? 100000);
assert.ok(Number.isSafeInteger(count) && count > 0);
const records = Array.from({ length: 1000 }, (_, id) => ({
  topic: 'bench.public.items', key: { id },
  value: {
    before: null, after: { id, value: `item ${id}` }, op: 'c',
    source: {
      version: '0.1.0', connector: 'postgresql', name: 'bench', ts_ms: 1780000000000,
      snapshot: false, db: 'postgres', sequence: '["123456","123457"]',
      ts_us: 1780000000000123n, ts_ns: 1780000000000123456n, schema: 'public',
      table: 'items', txId: 1234, lsn: 9876543210n, xmin: null, origin: null, origin_lsn: null,
    },
    ts_ms: 1780000000000, ts_us: 1780000000000123n, ts_ns: 1780000000000123456n,
  },
}));
const serializedSize = value => Buffer.byteLength(stringifyJson(value));
for (const record of records) assert.equal(jsonByteLength(record), serializedSize(record));
let checksum = 0;
for (let round = 1; round <= 4; round++) {
  for (const [name, measure] of round % 2
    ? [['serialized', serializedSize], ['counted', jsonByteLength]]
    : [['counted', jsonByteLength], ['serialized', serializedSize]]) {
    globalThis.gc?.();
    const cpu = process.cpuUsage();
    for (let i = 0; i < count; i++) checksum += measure(records[i % records.length]);
    const usage = process.cpuUsage(cpu);
    console.log(JSON.stringify({ round, name, count, cpuMs: (usage.user + usage.system) / 1000 }));
  }
}
console.log(JSON.stringify({ checksum }));
