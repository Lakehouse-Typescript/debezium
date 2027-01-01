# Sink connectors

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

[MongoDB sink connector](#mongodb-sink-connector) · [JDBC sink connector](#jdbc-sink-connector) · [Elasticsearch sink connector](#elasticsearch-sink-connector) · [Debezium Server sinks](#debezium-server-sinks)

Sinks write captured records to another system. The Connect worker and Debezium Server acknowledge records after the destination accepts them, so source progress follows completed writes.

## MongoDB sink connector

MongoDbSinkConnector applies Debezium change records to MongoDB collections through ordered bulk writes. It converts schema-aware Connect values and BSON payloads, resolves collection names from Kafka topics, and uses record keys, values, headers, or Kafka coordinates for document identity.

Configure mongodb.connection.string and sink.database for the target. Set primary.key.mode to choose record keys, values, headers, Kafka coordinates, or generated identifiers. Set delete.enabled and truncate.enabled to apply matching delete and truncate events.

The collection.name.format setting defaults to a topic placeholder with periods replaced by underscores, and supports source fields from Debezium envelopes. Configure primary.key.fields to select key fields, field.include.list or field.exclude.list to filter document fields, and batch.size to control bulk write groups. buffer.mode accepts deduplication and passthrough.

With `primary.key.mode=kafka`, documents are identified by `__connect_topic`, `__connect_partition`, and `__connect_offset`, as in Debezium.

Applications can provide collectionNamingStrategy and columnNamingStrategy callbacks to MongoDbSinkConnector when they use application-specific naming rules.

## JDBC sink connector

`JdbcSinkConnector` writes decoded Kafka Connect records to relational tables through PostgreSQL, MySQL/MariaDB, SQL Server, or Oracle Node drivers. The connector resolves Debezium envelopes, flattened records, keys, and tombstones, buffers up to `batch.size` records, and commits database writes before the worker advances Kafka offsets. Deadlocks, lock timeouts, and lost connections are retried `flush.max.retries` times (default 5) with a pause of `flush.retry.delay.ms` (default 1000).

```ts
import { JdbcSinkConnector } from 'debezium';

const connector = new JdbcSinkConnector();
const sinkConfig = {
  'connection.url': process.env.SINK_DATABASE_URL!,
  'connection.username': process.env.SINK_DATABASE_USER!,
  'connection.password': process.env.SINK_DATABASE_PASSWORD!,
  'insert.mode': 'upsert',
  'primary.key.mode': 'record_key',
  'delete.enabled': 'true',
  topics: 'inventory.public.customers',
};

const errors = connector.validate(sinkConfig);
if (errors.length > 0) throw new Error(errors.map((error) => error.message).join('; '));
```

`insert.mode` accepts `insert`, `upsert`, and `update`. `primary.key.mode` accepts `none`, `kafka`, `record_key`, `record_value`, and `record_header`; `primary.key.fields` selects specific key fields. `field.include.list` and `field.exclude.list` filter payload fields by name or `topic:field` selector. `delete.enabled` applies deletes and key-based tombstones, and `truncate.enabled` applies truncate events. Set `collection.table.format` to choose target names using `${topic}`, `${schema}`, and `${table}`. Additional target databases can register a `JdbcSinkClientProvider` with their dialect and client implementation.

On PostgreSQL and MySQL targets, the sink reads the column types of each table and converts dates, times, timestamps, decimals, bits, JSON, geometry, and arrays to match them. Set `schema.evolution=basic` to create missing tables and add missing columns on these targets; the default is `none`. A timestamp with a time zone that goes into a timezone-free column is written as local time in `use.time.zone`, which defaults to `UTC`.

MySQL connections use TLS when the server offers it. Add `?sslMode=required` to the connection URL to require TLS with a trusted certificate, `?sslMode=verify_identity` to check the host name too, or `?sslMode=disabled` to make a plaintext connection. Set `NODE_EXTRA_CA_CERTS` to trust a private certificate authority.

`primary.key.mode=kafka` uses the topic, partition, and offset of each record, so it needs a Kafka source. Debezium Server records omit the offset, so choose a different key mode for its JDBC and Elasticsearch sinks.

## Elasticsearch sink connector

`ElasticsearchSinkConnector` applies Debezium envelopes, flattened records, or plain structured records through the official Elasticsearch JavaScript client. The shared bulk writer supports document IDs from record keys, values, headers, or Kafka coordinates; upserts and deletes; topic and source based resource naming; field filters; projected Kafka metadata; index and data stream creation; and transient item retries.

```ts
import { ElasticsearchSinkConnector } from 'debezium/elasticsearch';

const connector = new ElasticsearchSinkConnector();
const sinkConfig = {
  'connection.url': 'http://localhost:9200',
  'primary.key.mode': 'record_key',
  'write.method': 'upsert',
  'collection.name.format': '${source.schema}_${source.table}',
  'event.format': 'auto',
  'batch.size': '500',
};

const errors = connector.validate(sinkConfig);
if (errors.length > 0) throw new Error(errors.map((error) => error.message).join('; '));
```

For Elastic Cloud, set `connection.cloud.id` and omit `connection.url`. Basic authentication, API keys, bearer tokens, and CA certificate verification are available under `connection.*`. `primary.key.mode` accepts `none`, `kafka`, `record_key`, `record_value`, and `record_header`; use `primary.key.fields` for composite IDs derived from values or headers. Value and header IDs require `document.id.non.key.ordering=last_write_wins` to make the cross-partition ordering choice explicit. `event.format` accepts `auto`, `debezium`, or `plain`; `tombstone.mode` accepts `auto`, `ignore`, `delete`, or `fail`. `write.method` accepts `upsert`, `index`, `create`, or `update`, with optional per-operation overrides. Dates, times, and timestamps are written as ISO 8601 text, decimals and integers keep all their digits, and requests that fail with a transient error are repeated up to `max.retries` times. Each `collection.name.format` placeholder requires a value. The sink reports a record error for an unresolved placeholder. Truncate handling is configured with `truncate.mode` and an explicit `truncate.allowed.resources` list for destructive modes. `DebeziumServer` can select the same sink with `debezium.sink.type=elasticsearch` and connector settings under `debezium.sink.elasticsearch.*`.

## Debezium Server sinks

`DebeziumServer` selects a sink with `debezium.sink.type`. Built-in choices include Kafka, Iceberg, JDBC, HTTP, Kinesis, SQS, SNS, Pub/Sub, Pulsar, Qdrant, Redis, NATS JetStream, RabbitMQ, RabbitMQ Streams, Infinispan, and Azure Event Hubs. Applications can register additional sinks.

### Iceberg

Replicate one PostgreSQL or SQLite topic into a local Iceberg table. Install the
optional package with `npm install iceberg-typescript`. Create the destination
once with columns matching the source row images.

```js
import { defineSchema, optional, required } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';

await LocalTable.create('./warehouse/orders', defineSchema([
  required('id', 'long'), optional('name', 'string'),
]));
```

In the capture application, supply the source connector and the destination
settings. This example uses a SQLite database with an `orders` table containing
an integer primary key `id` and a text column `name`.

```js
import { DebeziumServer, FileSourceOffsetStore, SqliteSourceConnector } from 'debezium';

const offsets = await FileSourceOffsetStore.open('./orders-offsets.json');
const server = DebeziumServer.builder({
  connector: new SqliteSourceConnector({ databaseFilePath: './app.db', topicPrefix: 'app' }),
  offsets,
  config: {
    'debezium.sink.type': 'iceberg',
    'debezium.sink.iceberg.location': './warehouse/orders',
    'debezium.sink.iceberg.topic': 'app.orders',
    'debezium.sink.iceberg.keys': 'id',
  },
}).build();
process.once('SIGINT', () => { void server.stop(); });
try {
  await server.run();
} finally {
  await offsets.close();
}
```

Use one ordered source partition and one writer per destination. Set the topic
to the exact source table topic. Only that topic supplies rows, and the server
acknowledges the entire input batch after success. Use a comma-separated list
of non-null primitive columns matching the source primary key. Supply complete
after images for every target column. The built-in PostgreSQL connector marks
unchanged TOAST values so an update keeps the previous value. Delete events
use the record key, and the sink skips the following tombstone.

When you call `writeBatch`, the sink copies the source identity, position,
operation, key and after image before waiting for earlier writes. You can
reuse row objects and byte buffers as soon as the call returns a promise.
After the commit, the acknowledgement callback receives the original records
in submission order.

Each batch keeps the latest change for each key. The merge and its PostgreSQL
commit LSN or SQLite change ID share a single table metadata commit. A retry
skips older positions and reconciles equal positions by key, so records sharing
one position can arrive in several batches. Keep the source offset file for
restarts. Use a fresh destination and offset store when changing source
identity, keys, or starting a fresh snapshot.

Use a destination with a table UUID. Each commit records the UUID and the
current snapshot with the source position. A restart verifies that main still
points to that snapshot or a chain of file replacements such as compaction.
Keep that history through the next sink write. The running sink also checks
that it still owns the checkpoint. After a rollback, restore the matching
snapshot and offsets together before restarting. Older checkpoints gain these
checks on the next write.

The SQLite connector supplies a change token with each live change ID. Records
from one primary key update share the token, so the delete and insert can
arrive in separate batches. Replays at the saved ID verify the token before
the sink acknowledges the batch.

For a local PostgreSQL example with logical replication, build the project
and run `pg_virtualenv -t -o wal_level=logical node scripts/verify-iceberg-postgres.mjs`.
The [example](../scripts/verify-iceberg-postgres.mjs) checks a snapshot, an
update, a delete and a 64-bit insert against a temporary Iceberg table.

### Kafka

With acknowledgements enabled, the KafkaJS sink and source writer track each
message's partition, including custom routing, and keep that route on retries.
Every selected topic and partition must return a successful receipt before the
source batch is acknowledged. The offset and status stores check their writes
too. Keep the default `acks=all` for replicated delivery. Setting `acks=0`
selects fire-and-forget delivery and skips receipt checks for the sink.


The KafkaJS Server sink and source writer accept producer interceptors through `KafkaProducerInterceptorRegistry`. Configure `debezium.sink.kafka.producer.interceptor.classes=io.debezium.tracing.DebeziumTracingProducerInterceptor` to read trace context from Kafka headers and publish traced records.

The sink splits large batches using an estimated 900 KiB send limit. Set `debezium.sink.kafka.batch.max.bytes` or the `maxBatchBytes` option to tune it for your broker. The estimate includes keys, values, headers, and framing. An individual record larger than the limit is sent on its own. Source records are acknowledged after all sends succeed, so a partial failure can replay records already delivered.

Like the Java producer, the sink waits for all replicas (`acks=all`) and sends idempotently. Setting `acks` to `0` or `1`, or `retries` to `0`, turns idempotence off.

### Redis Streams

The Redis sink writes events to Redis Streams. Set `debezium.sink.type` to `redis` and configure `debezium.sink.redis.address` as a `host:port` pair. `debezium.sink.redis.message.format` selects `compact` entries (the serialized key as the field name and value as the field value) or `extended` entries with `key`, `value`, and uppercase header fields. It supports Redis Cluster mode, TLS, replica acknowledgement with `wait.enabled`, heartbeat filtering, bounded batch retries, and memory-aware backpressure using Redis `INFO MEMORY`.

### NATS JetStream

The NATS JetStream sink publishes each serialized event to its mapped destination subject and includes serialized source headers. Configure `debezium.sink.nats-jetstream.url`; optional settings provide JWT/seed, username/password, stream creation, subject lists, memory or file storage, asynchronous publish acknowledgements, and synchronous retry backoff.

### RabbitMQ

The RabbitMQ sink publishes each serialized event to the configured exchange, or to the mapped source destination when `debezium.sink.rabbitmq.exchange` is empty. Set `debezium.sink.type` to `rabbitmq`; `debezium.sink.rabbitmq.routingKey.source` selects `static` (default), `topic`, or `key`. Source headers and delivery mode are sent with each message, null values use `debezium.sink.rabbitmq.null.value`, and source records are acknowledged after publisher confirms. Connection settings use `debezium.sink.rabbitmq.connection.*`; TLS accepts CA, certificate/key, or PKCS#12 file paths.

### RabbitMQ Streams

The RabbitMQ Stream sink publishes to native streams or super streams, maps each event's serialized source headers to application properties, and acknowledges records after broker confirmations. Set `debezium.sink.type` to `rabbitmqstream`; `debezium.sink.rabbitmqstream.stream` selects a fixed destination, while an omitted stream maps from the source destination. Stream retention, super-stream partitions, producer batching, filtering, and PEM, PKCS#12, or JKS TLS stores are configurable under `debezium.sink.rabbitmqstream.*`.

### JDBC

The JDBC Server sink delegates to the JDBC sink connector task for PostgreSQL, MySQL/MariaDB, SQL Server, and Oracle writes. Set `debezium.sink.type` to `jdbc` and provide JDBC connector settings under `debezium.sink.jdbc.*`; each Server batch is committed to the target database before its source records are acknowledged.

### Infinispan

The Infinispan sink writes non-null event values to a Hot Rod cache by their serialized keys and acknowledges each batch after `putAll` completes. Set `debezium.sink.type` to `infinispan` and configure `debezium.sink.infinispan.server.host`, `debezium.sink.infinispan.cache`, and optional server port and credentials.

### Azure Event Hubs

The Azure Event Hubs sink sends serialized values with source headers as application properties and acknowledges records after every batch is accepted. Set `debezium.sink.type` to `eventhubs` and configure `debezium.sink.eventhubs.connectionstring` and `debezium.sink.eventhubs.hubname`; optional settings select a partition, a partition key, dynamic routing, and a maximum batch size.

### Amazon SQS

The SQS sink sends serialized event values to one queue in source order. SQS requires a nonempty message body, so the sink acknowledges tombstones locally and skips delivery. Configure it with `debezium.sink.type: 'sqs'`, `debezium.sink.sqs.region`, and `debezium.sink.sqs.queue.url`. It also accepts `debezium.sink.sqs.endpoint` for local AWS-compatible services, `debezium.sink.sqs.credentials.profile` for a named AWS profile, and `debezium.sink.sqs.fifo.message.group.id` for FIFO queues (default `cdc-group`). The AWS SDK uses its Node.js credential provider chain by default when you omit the profile.

### Amazon Kinesis

Set `debezium.sink.type=kinesis` and `debezium.sink.kinesis.region`. By default,
the topic names the stream and the serialized key selects the partition.
Keyless records share `debezium.sink.kinesis.null.key` (default `default`).
Each request holds up to `debezium.sink.kinesis.batch.size` records (default 500)
and 10 MiB including partition keys.

Within a batch the sink waits for a successful receipt before sending another
change for the same stream and partition key. This prevents a failed update
from being retried after a later delete. A frequently repeated key will need
more requests. [PutRecords](https://docs.aws.amazon.com/kinesis/latest/APIReference/API_PutRecords.html)
can deliver entries in a different order from the request.

### Amazon SNS

Set `debezium.sink.type=sns` and `debezium.sink.sns.region`. Use a topic ARN
as the destination, prepend `debezium.sink.sns.topic.arn.prefix`, or supply
`debezium.sink.sns.topic.arn` as a fallback. The sink sends up to ten messages
per request, with a 256 KiB limit including header attributes. It acknowledges
tombstones locally because SNS requires a nonempty body.

For FIFO topics, the sink sends at most one message per group in each request.
It reads the group from `debezium.sink.sns.message.group.id.header` (default
`aggregateId`), then the record key, then `default`. Structured keys use the
field values as JSON, including exact 64-bit integers. To supply a deduplication
ID, set `debezium.sink.sns.fifo.message.dedup.id.header`.

### Kinesis and SNS retries

Under `debezium.sink.kinesis.` or `debezium.sink.sns.`, `default.retries`
counts retries after the first send (default 5). Set it to 0 for one send.
`retry.interval.ms` sets the delay between retries (default 1000). The
corresponding TypeScript options are `maxRetries` and `retryIntervalMs`.
The AWS SDK has its own retry settings.

If a request partially succeeds, the sink resends only the failed entries.
If the request ends before a response arrives, the sink can resend all pending
entries. A missing or inconsistent receipt stops the write before the sink
acknowledges that request. A restart can replay records.

### Google Cloud Pub/Sub

The Google Cloud Pub/Sub sink maps each source destination to a Pub/Sub topic, publishes serialized values with event headers as attributes, and waits for publish confirmations before acknowledging a Server batch. Ordering uses `debezium.sink.pubsub.ordering.key` when configured, otherwise the serialized record key or `debezium.sink.pubsub.null.key`. Configure `debezium.sink.type: 'pubsub'`; optional settings select the project, regional endpoint, emulator address, publisher batching thresholds, flow control, and retry timeouts.

### Apache Pulsar

Install the optional native Pulsar client when using this sink:

```sh
npm install pulsar-client
```

The Apache Pulsar sink maps each source destination to a topic under the configured tenant and namespace, publishes serialized values with record keys and headers, and acknowledges Server batches after message sends and producer flushes complete. Set `debezium.sink.type: 'pulsar'` and `debezium.sink.pulsar.client.serviceUrl`; client and producer options pass through under `debezium.sink.pulsar.client.*` and `debezium.sink.pulsar.producer.*`. The sink also accepts `tenant`, `namespace`, `null.key`, `timeout`, and `producer.batcherBuilder` settings under `debezium.sink.pulsar.*`.

### Qdrant

The Qdrant sink maps each source destination to a collection, uses UUID or 64-bit primary keys as point IDs, reads FloatVector or DoubleVector fields as vectors, and maps selected scalar fields to payloads. Envelope create, update, and snapshot events upsert points; deletes and tombstones remove them. Set `debezium.sink.type: 'qdrant'`; `debezium.sink.qdrant.vector.field.names` selects vector fields when a collection has more than one, and `debezium.sink.qdrant.field.include.list.<collection>` selects payload fields. Qdrant uses the Connect schema to map each field type.

### HTTP

The HTTP sink sends serialized events to a webhook with configurable retries, headers, batching, OAuth2, JWT, or Standard Webhooks authentication. Its `format` option supplies the matching Engine value format; `withFormat` can select key and header formats independently:

```ts
import {
  DebeziumServer,
  EngineChangeEvent,
  HttpServerSink,
  MemorySourceOffsetStore,
  PostgresSourceConnector,
} from 'debezium';

const server = DebeziumServer.builder<EngineChangeEvent<null, string, string>>({
  connector: await PostgresSourceConnector.open({
    connection: { database: 'app' },
    slotName: 'app_slot',
    publicationName: 'app_publication',
    topicPrefix: 'app',
  }, './postgres-checkpoint.json'),
  config: {},
  offsets: new MemorySourceOffsetStore(),
  sink: new HttpServerSink({ url: 'https://events.example.com', format: 'json', batchEnabled: true }),
})
  .withFormat({ value: 'json', header: 'json' })
  .build();
```

`HttpServerSink` reads `K_SINK` when `url` is omitted. `HttpServerSink.fromConfig()` maps Java-compatible `debezium.sink.http.*` and `debezium.format.value` properties, and the Server maps `debezium.format.*` into Engine converters. Batch values are sent as a JSON array and use the first event's headers. `format` selects `application/json`, `application/cloudevents+json`, or `avro/bytes`; other formats use JSON content type unless `contentType` is provided.
