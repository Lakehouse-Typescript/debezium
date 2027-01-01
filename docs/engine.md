# Embedded Engine and Server

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

[Run the embedded Engine](#run-the-embedded-engine) · [Deliver relational row changes](#deliver-relational-row-changes) · [Run the Server with Kafka](#run-the-server-with-kafka) · [Signals and health checks](#signals-and-health-checks)

Use the Engine when your application should receive records directly. Use the Server when you want a managed source-to-sink pipeline.

## Run the embedded Engine

Build an embedded engine from a registered connector name. Set `offset.storage.file.filename` and `name` in its configuration to keep offsets in a file between runs. The file has the format of Debezium for Java. `offset.storage` selects another store with the same properties as in the [Connect worker](connect-worker.md). By default, the engine keeps offsets in memory and starts fresh on each launch.

You can also pass a `FileSourceOffsetStore`, `RedisSourceOffsetStore`, or another `SourceOffsetStore` with `withOffsetStore`. It has priority over the configuration, and you close it after the engine stops. `RedisSourceOffsetStore.fromConfig(config, connectorName)` reads Java-compatible `offset.storage.redis.*` properties and uses the `metadata:debezium:offsets` hash by default:

```ts
import { RedisSourceOffsetStore } from 'debezium';

const offsets = await RedisSourceOffsetStore.fromConfig({
  'offset.storage.redis.address': 'localhost:6379',
}, 'postgres-app');
```

`engine.getSignaler().signal({ id, type, data, additionalData })` sends an in-process signal. Each source task receives its own `context.signalChannel` reader, so startup-queued and live signals reach every task. Tasks may handle signals sequentially through `handleSignal(signal, command)` while polling continues, or read them with `read()` / `next()` themselves. The worker supplies decoded commands for Debezium's standard `log`, `schema-changes`, and snapshot actions; `parseStandardSignalCommand(signal)` and `parseSnapshotSignal(signal)` are also available directly. A record notification is acknowledged after its handler completes:

```ts
import { DebeziumEngine } from 'debezium';

const shutdown = new AbortController();
const stop = () => shutdown.abort();
process.once('SIGINT', stop);

const engine = DebeziumEngine.builder({
  connectorName: 'io.debezium.connector.postgresql.PostgresConnector',
  config: {
    'topic.prefix': 'app',
    'database.hostname': 'localhost',
    'database.port': '5432',
    'database.user': 'debezium',
    'database.password': process.env.POSTGRES_PASSWORD ?? '',
    'database.dbname': 'app',
    'slot.name': 'app_slot',
    'publication.name': 'app_publication',
  },
})
  .notifying((record) => {
    if (record.value !== null) console.log(record.topic, record.value);
  })
  .onConnectorLifecycle({
    connectorStarted: () => console.log('Connector started'),
    taskStarted: (taskId) => console.log(`Task ${taskId} started`),
  })
  .onCompletion((success, message, error) => {
    if (!success) console.error(message, error);
  })
  .build();

try {
  await engine.run({ signal: shutdown.signal });
} finally {
  process.removeListener('SIGINT', stop);
}
```

The Engine defaults to periodic offset commits using `offset.flush.interval.ms` (60 seconds by default); its first processed batch is committed immediately. Use `withOffsetCommitPolicy(OffsetCommitPolicies.always())` to commit each batch, or provide a custom policy that receives the message count and elapsed time since the last commit. Pending offsets flush when the Engine stops.

Engine source transformations and record conversion run with bounded asynchronous concurrency. `record.processing.threads` sets the maximum number of in-flight records and defaults to the available CPU count; set it to a positive integer or `AVAILABLE_CORES`. The Engine preserves record order when delivering each batch to a `ChangeConsumer`. For a single-record notification handler, `record.processing.order=UNORDERED` delivers each completed record as soon as it is transformed and formatted; offsets follow successful handler completion.

Select a built-in Engine serialization format with `withFormat`. Value formats include `connect`, `json`, `json-byte-array`, `simple-string`, `binary`, `cloud-events`, `avro`, `protobuf`, `json-schema`, and `client-provided`; key and header formats can be selected independently. The Engine wraps converted fields in `EngineChangeEvent`, which retains the source record for offset-aware processing. Avro, Protobuf, JSON Schema, Apicurio, and client-provided converter classes can be supplied through a `ConverterRegistry`:

```ts
import { DebeziumEngine, EngineChangeEvent } from 'debezium';

const engine = DebeziumEngine.builder<EngineChangeEvent<string, string>>({
  connectorName: 'io.debezium.connector.postgresql.PostgresConnector',
  config: { 'topic.prefix': 'app' },
})
  .withFormat({ key: 'json', value: 'json', header: 'json' })
  .notifying((event) => console.log(event.destination, event.key, event.value))
  .build();
```

For direct control of connector construction and batch acknowledgements, use the engine options API:

```ts
import { open } from 'node:fs/promises';
import {
  DebeziumEngine,
  MemorySourceOffsetStore,
  PostgresSourceConnector,
  stringifyJson,
} from 'debezium';

const connector = await PostgresSourceConnector.open({
  connection: { database: 'app' },
  slotName: 'app_slot',
  publicationName: 'app_publication',
  topicPrefix: 'app',
}, './postgres-checkpoint.json');
const offsets = new MemorySourceOffsetStore();
const output = await open('./engine-events.ndjson', 'a');
const engine = new DebeziumEngine({
  connector,
  config: {},
  offsets,
  consumer: {
    async handleBatch(records, committer) {
      const contents = `${records.map((record) => stringifyJson({
        topic: record.topic,
        key: record.key,
        value: record.value,
        timestamp: record.timestamp,
        headers: record.headers,
      })).join('\n')}\n`;
      await output.writeFile(contents);
      await output.sync();
      for (const record of records) committer.markProcessed(record);
      committer.markBatchFinished();
    },
  },
});

const stop = () => { void engine.stop(); };
process.once('SIGINT', stop);
process.once('SIGTERM', stop);
try {
  await engine.run();
} finally {
  process.removeListener('SIGINT', stop);
  process.removeListener('SIGTERM', stop);
  await output.close();
  await offsets.close();
}
```

## Deliver relational row changes

Use `relationalChangeConsumer` with the default Connect format to send one table to a row-oriented destination. The consumer validates each batch before calling the writer. It acknowledges the original records after the writer resolves. Return a promise for the durable write so the Engine can replay a failed batch.

```ts
import { relationalChangeConsumer } from 'debezium/engine';
import { Change, pipeline } from 'seatunnel-typescript';

const consumer = relationalChangeConsumer({
  topic: 'shop.orders',
  columns: ['id', 'amount'],
  async write(changes) {
    const rows = changes.map(({ row, kind }) => new Change(row, kind));
    await pipeline(rows).write(destination);
  },
});
```

Pass `consumer` to the Engine and configure `destination` as a SeaTunnel sink that accepts the selected fields. A snapshot or create produces `INSERT`, an update produces adjacent `UPDATE_BEFORE` and `UPDATE_AFTER` images, and a delete produces `DELETE`. Both halves of an update retain the same original `record`. Its source partition and offset can identify the change on replay.

The consumer acknowledges other topics and tombstones together with the selected records. Use a dedicated engine for the selected topic. Request columns present in each image. For PostgreSQL, full replica identity supplies previous values for updates and deletes. A key projection also supports key-only images. Before delivery, the engine stops the batch if a required column is absent or an operation falls outside the supported set. The writer receives native values including bigint, byte arrays, nested rows and nulls.

## Run the Server with Kafka

Use the standalone server with the KafkaJS sink to publish batches to Kafka:

```ts
import {
  DebeziumServer,
  MemorySourceOffsetStore,
  PostgresSourceConnector,
} from 'debezium';

const server = DebeziumServer.builder({
  connector: await PostgresSourceConnector.open({
    connection: { database: 'app' },
    slotName: 'app_slot',
    publicationName: 'app_publication',
    topicPrefix: 'app',
  }, './postgres-checkpoint.json'),
  config: {
    'debezium.sink.type': 'kafka',
    'debezium.sink.kafka.producer.bootstrap.servers': 'localhost:9092',
  },
  offsets: new MemorySourceOffsetStore(),
}).build();

server.start();
process.once('SIGINT', () => { void server.stop(); });
process.once('SIGTERM', () => { void server.stop(); });
await server.wait();
```

## Signals and health checks

Expose the Server signal endpoint and health probes with `DebeziumServerApi`:

```ts
import { DebeziumServerApi } from 'debezium';

const api = new DebeziumServerApi(server, { enabled: true, host: '0.0.0.0', port: 8080 });
await api.listen();
```

`POST /api/signals` accepts `{ "id": "snapshot-1", "type": "execute-snapshot", "data": "{...}" }` and returns `202` when queued. The API also serves `/q/health/live`, `/q/health/ready`, and `/q/health`.
