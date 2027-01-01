# Checkpoints and schema history

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

A checkpoint saves how far a connector has read. Schema history saves table definitions at the same source position. Together, they let a connector restart and continue with the correct table structure.

## Choose an offset store

The package supports these offset stores:

| Store | Good fit |
| --- | --- |
| Memory | Local tests and short-lived runs |
| File | A single process on one machine |
| Kafka | Shared progress for services that use Kafka |
| Redis | Shared progress for services that use Redis |

The embedded Engine and the Server use memory unless `offset.storage` or `offset.storage.file.filename` is set. The PostgreSQL command-line runner uses a local file. The Connect worker uses Kafka by default and also supports file, memory, Redis, and custom stores. See the [Connect worker guide](connect-worker.md) for its offset settings.

A file store is locked by the process that uses it. When you pass your own `FileOffsetStore` through the embedded Engine’s `offsets` option, await `store.close()` after the engine stops to release the lock before reopening the file in the same process. The engine closes stores it creates from configuration. The lock is released when the process ends, also after a crash. On a shared file system, another host can take over a lock whose owner has been silent for 60 seconds.

## MySQL and MariaDB schema history

Schema history records table definitions and DDL changes with their binlog positions. On restart, the connector uses the definition that matches its saved offset.

For a file store, set `schema.history.internal.file.filename`:

```ts
const mysqlConfig = {
  'topic.prefix': 'inventory',
  'schema.history.internal.file.filename': '/var/lib/debezium/inventory-schema-history.jsonl',
};
```

By default, the history includes all non-system tables. Set `schema.history.internal.store.only.captured.tables.ddl` or `schema.history.internal.store.only.captured.databases.ddl` to match the configured capture scope.

## Choose schema-history storage

The MySQL, MariaDB, Oracle, and SQL Server connectors support file, Kafka, Redis, S3, and Azure Blob history stores.

For Kafka, set `schema.history.internal.kafka.topic` and `schema.history.internal.kafka.bootstrap.servers`. TLS and SASL options use the same `schema.history.internal.kafka.*` prefix:

```ts
const mysqlKafkaConfig = {
  'topic.prefix': 'inventory',
  'schema.history.internal.kafka.topic': 'dbz.schema-history.inventory',
  'schema.history.internal.kafka.bootstrap.servers': 'kafka-1:9092,kafka-2:9092',
  'schema.history.internal.kafka.security.protocol': 'SASL_SSL',
  'schema.history.internal.kafka.sasl.mechanism': 'SCRAM-SHA-512',
  'schema.history.internal.kafka.sasl.username': process.env.KAFKA_USER!,
  'schema.history.internal.kafka.sasl.password': process.env.KAFKA_PASSWORD!,
};
```

For Redis, set `schema.history.internal.redis.address`. The default stream key is `metadata:debezium:schema_history`. Use `schema.history.internal.redis.key` to choose another key. Redis supports TLS, Redis Cluster, retries, authentication, and replica acknowledgement.

For S3, set `schema.history.internal.s3.region.name`, `schema.history.internal.s3.bucket.name`, and `schema.history.internal.s3.object.name`. The AWS SDK credential chain is used by default. Static keys, custom endpoints, and path-style URLs are also supported.

For Azure Blob Storage, set `schema.history.internal.azure.storage.account.container.name` and `schema.history.internal.azure.storage.blob.name`. Use a connection string or Azure credential-chain authentication. Set `schema.history.internal.azure.storage.account.blob.endpoint` for a custom or sovereign-cloud endpoint.

Oracle history contains table snapshots and mining DDL. SQL Server history contains captured table schemas. Both restore their table definitions from the saved source offset.

## S3 claim checks for large records

`EnforceRecordSize` can store selected record fields in S3 and place a reference in the event. Configure an S3 base path and region. The AWS SDK credential chain is used by default.

```ts
const claimCheckConfig = {
  transforms: 'size',
  'transforms.size.type': 'io.debezium.transforms.EnforceRecordSize',
  'transforms.size.max.bytes': '1048576',
  'transforms.size.strategy': 'claim_check',
  'transforms.size.claim.check.columns.include.list': '^inventory\\.customers\\.payload$',
  'transforms.size.claim.check.storage.class': 'io.debezium.storage.s3.S3OversizedRecordStorage',
  'transforms.size.claim.check.storage.base.path': 's3://claim-check-bucket/debezium/oversized',
  'transforms.size.claim.check.storage.region': 'us-west-1',
};
```

The reference contains the S3 URI, payload size, and SHA-256 digest. S3-compatible endpoints and path-style URLs are available through `claim.check.storage.endpoint` and `claim.check.storage.force.path.style`.
