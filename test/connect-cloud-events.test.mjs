import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { test } from 'node:test';
import { CloudEventsConverter, createConnectConverterSet, Schema, Struct } from '../dist/index.js';

const text = Schema.STRING_SCHEMA;
const optional = (type) => Schema.primitive(type, { optional: true });
const struct = (options, fields) => Schema.struct(Object.entries(fields).map(([name, schema]) => ({ name, schema })), options);
const fill = (schema, values) => Object.entries(values).reduce((result, [name, value]) => result.put(name, value), new Struct(schema));

const source = struct({ name: 'io.debezium.connector.postgresql.Source' }, {
  connector: text, name: text, ts_ms: Schema.INT64_SCHEMA, db: text, sequence: optional('string'), txId: optional('int64'), lsn: optional('int64'),
});
const row = struct({ name: 'srv.public.t.Value', optional: true }, {
  id: Schema.INT32_SCHEMA,
  price: new Schema('bytes', { optional: true, name: 'org.apache.kafka.connect.data.Decimal', version: 1, parameters: { scale: '2' } }),
});
const transaction = struct({ name: 'event.block', version: 1, optional: true }, { id: text, total_order: Schema.INT64_SCHEMA });
const envelope = struct({ name: 'srv.public.t.Envelope', version: 2 }, {
  before: row, after: row, source, transaction, op: text, ts_ms: optional('int64'),
});
const event = fill(envelope, {
  after: fill(row, { id: 1, price: Buffer.from([0x04, 0xd2]) }),
  source: fill(source, { connector: 'postgresql', name: 'srv', ts_ms: 1_704_164_645_000n, db: 'shop', txId: 5n, lsn: 9_007_199_254_740_993n }),
  op: 'c',
});

// The layout matches the output of CloudEventsConverter in Debezium 3.8.0.Final.
test('CloudEvents applies its json.* settings and always lists the transaction attributes', () => {
  const converter = new CloudEventsConverter();
  converter.configure({ 'json.schemas.enable': 'false', 'json.decimal.format': 'NUMERIC' }, false);
  assert.equal(Buffer.from(converter.fromConnectData('t', envelope, event)).toString(),
    '{"id":"name:srv;lsn:9007199254740993;txId:5;sequence:null","source":"/debezium/postgresql/srv","specversion":"1.0",' +
    '"type":"io.debezium.connector.postgresql.DataChangeEvent","time":"2024-01-02T03:04:05.000Z","datacontenttype":"application/json",' +
    '"iodebeziumop":"c","iodebeziumconnector":"postgresql","iodebeziumname":"srv","iodebeziumtsms":"1704164645000","iodebeziumdb":"shop",' +
    '"iodebeziumsequence":null,"iodebeziumtxId":"5","iodebeziumlsn":"9007199254740993","iodebeziumtxid":null,"iodebeziumtxtotalorder":null,' +
    '"data":{"before":null,"after":{"id":1,"price":12.34}}}');
});

test('CloudEvents passes its avro.* settings to the Avro converter', async (t) => {
  const subjects = [];
  const registry = createServer((request, response) => {
    subjects.push(decodeURIComponent(request.url.split('/')[2]));
    request.resume();
    response.setHeader('content-type', 'application/json');
    response.end(JSON.stringify({ id: subjects.length }));
  });
  await new Promise((resolve) => registry.listen(0, '127.0.0.1', resolve));
  t.after(() => { registry.closeAllConnections(); registry.close(); });
  const url = `http://127.0.0.1:${registry.address().port}`;
  const { value: converter } = createConnectConverterSet({ config: {
    'value.converter': 'io.debezium.converters.CloudEventsConverter',
    'value.converter.data.serializer.type': 'avro',
    'value.converter.avro.schema.registry.url': url,
  } });
  const message = JSON.parse(Buffer.from(await converter.fromConnectDataAsync('t', envelope, event)).toString());
  assert.deepEqual([message.datacontenttype, message.dataschema], ['application/avro', `${url}/schemas/ids/1`]);
  assert.deepEqual(subjects, ['t-value']);
});
