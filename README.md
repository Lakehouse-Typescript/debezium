# Debezium for TypeScript

Debezium for TypeScript is a standalone TypeScript implementation of Debezium connectors and change data capture APIs, maintained by Iceberg Capybara. It provides CockroachDB, SQLite, PostgreSQL, MySQL, MariaDB, SQL Server, Oracle, and MongoDB source connectors, JDBC, MongoDB, and Elasticsearch sinks, and Connect, Engine, and Server APIs. Use the included command line runner or connect the engine to a custom TypeScript sink.

## Features

- Takes a consistent initial snapshot and continues from PostgreSQL's logical replication stream, using publication columns and row filters with `pgoutput` and table filters with `decoderbufs`.
- Supports the PostgreSQL `pgoutput` and `decoderbufs` output plugins with transaction-aware event conversion and resumable offsets.
- Takes consistent initial snapshots for MySQL and MariaDB, then streams committed binlog row changes with GTID or file-position recovery.
- Captures SQLite changes with transactionally written triggers and a resumable local change log, alongside snapshots and schema-change records.
- Streams CockroachDB enriched changefeed events through sinkless SQL streaming or intermediate Kafka topics, reuses matching feeds across restarts, recovers stale cursors in `when_needed` mode, and supports grouped feeds, sink tuning, PEM transport security, typed Connect records, and resolved timestamp offsets.
- Uses the shared snapshotter registry for CockroachDB `configuration_based` and custom snapshot modes.
- Runs signal-driven MySQL and MariaDB incremental snapshots with composite-key chunk scans, watermark-based change reconciliation, pause, resume, stop, and restartable offsets.
- Runs PostgreSQL incremental snapshots with signal-table watermarks or PostgreSQL transaction-snapshot watermarks in `read.only` mode.
- Publishes MySQL and MariaDB schema-change history records for snapshot tables and recognized table or database DDL; enabled by default.
- Publishes PostgreSQL snapshot schema-change history records with table and column metadata, including schema-only startup; enabled by default.
- Captures SQL Server CDC tables with initial snapshots, ordered insert/update/delete events, resumable LSN offsets, optional transaction metadata, and schema history.
- Captures MongoDB replica-set and sharded-cluster change streams, stores BSON resume tokens, and snapshots selected collections on initial startup.
- Runs signal-driven MongoDB incremental snapshots with chunked `_id` scans, watermark-based change deduplication, pause, resume, stop, and restartable snapshot offsets.
- Takes Oracle SCN-consistent table snapshots, publishes snapshot and live table schema history, and streams committed redo-log changes through LogMiner or OpenLogReplicator with resumable SCN offsets.
- Includes stored generated columns in snapshots when the publication includes them.
- Applies table include or exclude patterns consistently to snapshots and streamed row events.
- Applies column include or exclude patterns to row values while preserving message keys.
- Snapshots ordinary publication tables independently and includes partitions when a partitioned root is published.
- Parses PostgreSQL arrays with each element type's delimiter, including `box[]` values.
- Resumes from a durable checkpoint at transaction boundaries.
- Emits create, update, delete, read, truncate, and logical-message records.
- Supports transaction metadata, delete tombstones, heartbeat records, reconnect backoff, and custom sinks.
- Names data topics with Debezium's default, schema, regex-routing, and Unicode strategies, including physical-table key fields for routed records.
- Supports configurable PostgreSQL snapshot isolation levels.
- Supports a configurable delay before each new snapshot starts.
- Configures PostgreSQL `BYTEA` values as bytes, Base64, URL-safe Base64, or hexadecimal strings.
- Supports numeric and exact ISO duration representations for PostgreSQL intervals.
- Supports precise, string, and double representations for PostgreSQL numeric values.
- Includes a durable JSON Lines sink and a `debezium-ts` command line runner.
- Provides Connect-compatible schemas, structs, source records, task contracts, and a reusable source worker.
- Emits schema-aware PostgreSQL Connect keys and Debezium envelopes for snapshots, WAL changes, transaction records, heartbeats, and logical messages.
- Parses typed connector configuration with defaults, field validation, and secret redaction.
- Registers typed source and sink connector plugins by name and alias for runtime discovery.
- Runs multiple source and sink connectors through a supervised worker with connector and task status, pause, stop, and resume operations.
- Serves connector configuration, status, task, plugin validation, and source offset management through a Connect REST API.
- Tracks source topics after broker acknowledgement and sink topics when Kafka partitions are assigned.
- Runs sink connector tasks through a transport-neutral worker with partition lifecycle callbacks, offset safety, retries, and SMTs.
- Includes a KafkaJS consumer adapter that decodes Kafka messages and commits offsets selected by sink tasks.
- Includes a KafkaJS source writer that waits for broker acknowledgements before source offset commits.
- Provides sink records and sink connector/task contracts with original Kafka offsets preserved across record transforms.
- Runs source connectors through an embedded engine with batch callbacks, processing acknowledgements, tombstone handling, and durable offset commits.
- Supports periodic, always, and custom Engine offset commit policies, evaluated during record batches and idle polls.
- Stops the embedded Engine or Server from record-level before or after strategies with access to the record and connector configuration.
- Provides `DebeziumEngine.getSignaler()` and an in-process signal queue on source task contexts for connector actions.
- Runs an embedded Debezium Server lifecycle that forwards acknowledged batches through an injected sink.
- Publishes Debezium Server events to Redis Streams with compact or extended fields, retry handling, and memory-aware backpressure.
- Publishes Debezium Server events to NATS JetStream subjects with message headers, sync retry or async acknowledgement modes, and optional stream creation.
- Publishes Debezium Server events to RabbitMQ exchanges with topic, static, or key routing and publisher-confirm checkpoints.
- Publishes Debezium Server events to Google Cloud Pub/Sub with ordering keys, headers, batching, retries, and delivery acknowledgements.
- Includes a KafkaJS sink that serializes Connect keys, values, and headers and waits for broker acknowledgements before committing source offsets.
- Applies Debezium envelopes, flattened events, and plain records to Elasticsearch using the same bulk writer from Connect and Server.
- Runs PostgreSQL through the shared source-task API with transaction-batched backpressure and WAL acknowledgement after consumer offset commits.
- Builds Debezium envelopes with read, create, update, delete, truncate, and message operations.
- Builds transaction metadata schemas and begin/end records with per-collection event counts.
- Preserves event timestamp precision in millisecond, microsecond, and nanosecond envelope fields.
- Converts Connect records to and from schema-aware JSON, including exact 64-bit integers and Decimal values.
- Includes Kafka Connect string, byte-array, simple-header, schema-aware JSON, Schema Registry Avro, and Protobuf converters.
- Applies ordered single-message transformations, including Debezium event unwrapping, schema-change filtering, delete modes, metadata fields and headers, logical topic routing, and header-driven field removal.
- Runs scripting filters and content-based routers with Graal.js expressions and file-backed WebAssembly modules through `wasm.chicory` or `wasm.chicory-interpreter`.
- Includes MongoDB ExtractNewDocumentState with Extended JSON parsing, BSON-aware Connect schemas, partial update reconstruction, and configurable array and timestamp representations.
- Includes MongoToRelationalMapper for converting MongoDB before/after JSON into inferred Connect structs or collection-specific field mappings.
- Converts Debezium float, double, and sparse vector fields to JSON with the registered `VectorToJsonConverter` SMT.
- Includes Kafka Connect `Cast`, `DropHeaders`, `ExtractField`, `Filter`, `Flatten`, `HeaderFrom`, `InsertHeader`, `MaskField`, `ReplaceField`, `SetSchemaMetadata`, `TimestampConverter`, `TimestampRouter`, `ValueToKey`, `RegexRouter`, `HoistField`, and `InsertField` transformations, plus Debezium scripting-based message filtering and content-based routing, relational and MongoDB outbox routing, PostgreSQL TimescaleDB topic routing and logical-message decoding, field-to-JSON string conversion, logical topic routing, schema-change filtering, header-to-value mapping, vector conversion, WKB/EWKB geometry format conversion, geometry coordinate swapping, source schema extraction, MySQL snapshot read-to-create conversion, and JDBC collection/field naming transforms.
- Runs asynchronous transformations through the source worker, sink worker, Engine, and Server transformation chains.
- Adds `ActivateTracingSpan` with OpenTelemetry context extraction, span attributes, envelope timestamps, and propagated record headers.
- Emits OpenLineage RUNNING events for newly observed topics and schemas, with Kafka schema facets, job metadata, HTTP and console transports, and a pluggable emitter factory.
- Exposes SQL Server LSN and transaction-log position primitives from the `sqlserver` package entry point.
- Adds changed and unchanged column names to configured record headers for update events.
- Routes records to deterministic Kafka partitions using configured payload, key, or change-envelope fields with Java or Murmur hashing.
- Stores source offsets in memory, atomic files, compacted Kafka topics, or Redis hashes.
- Persists MySQL and MariaDB schema history in Java-compatible JSON Lines files, Kafka topics, or Redis Streams, then restores table schemas through the committed binlog position.
- Persists Oracle and SQL Server table schemas in the same file, Kafka, or Redis history backends, then restores table definitions through the committed source offset.

Configure `schema.history.internal.file.filename` on a MySQL or MariaDB connector to keep schema history across task restarts:

```ts
const mysqlConfig = {
  'topic.prefix': 'inventory',
  'schema.history.internal.file.filename': '/var/lib/debezium/inventory-schema-history.jsonl',
};
```

The file stores snapshot table definitions and DDL with their binlog coordinates, so a restarted task rebuilds the schema that matches its saved source offset. By default, history covers all non-system tables, matching Debezium’s Java behavior. Set `schema.history.internal.store.only.captured.tables.ddl` or `schema.history.internal.store.only.captured.databases.ddl` to focus the stored history on the configured capture scope.

Relational connectors and MongoDB accept the Java class names for Debezium's built-in topic naming strategies through `topic.naming.strategy`. Regex strategies use full-match expressions and Java-style capture group replacements; they add `__dbz__physicalTableIdentifier` to each structured key by default so records routed from different collections remain distinct. Set `topic.key.enforce.uniqueness=false` when source keys are already globally unique. Unicode strategies encode topic characters outside Kafka's ASCII topic alphabet as `_uXXXX` sequences.

```ts
const routedPostgresConfig = {
  'topic.prefix': 'inventory',
  'topic.naming.strategy': 'io.debezium.schema.SchemaRegexTopicNamingStrategy',
  'topic.regex': '^inventory\\.public\\.(.*)$',
  'topic.replacement': 'inventory.$1',
};
```

The built-in strategies can also be passed directly to connector options, or extended through `TopicNamingStrategyRegistry` for application-defined routing.

Set `schema.name.adjustment.mode` and `field.name.adjustment.mode` to `avro` or `avro_unicode` when output schemas need Avro-compatible names. Both settings default to `none`; the field mode automatically uses `avro` when a Confluent or Apicurio Avro converter is configured. Name adjustment runs in the shared source worker before SMTs, so it applies consistently to Connect, the Embedded Engine, and Server records.

```ts
const avroConfig = {
  'field.name.adjustment.mode': 'avro',
  'schema.name.adjustment.mode': 'avro_unicode',
};
```

For Kafka storage, set `schema.history.internal.kafka.topic` and `schema.history.internal.kafka.bootstrap.servers`. Kafka TLS and SASL settings are available under the same `schema.history.internal.kafka.*` prefix:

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

For Redis storage, set `schema.history.internal.redis.address`. The default stream key is `metadata:debezium:schema_history`; configure `schema.history.internal.redis.key` to choose another key. Redis history uses the Java-compatible `schema` stream field and supports authentication, TLS key stores, Redis Cluster, retries, and replica acknowledgement through `schema.history.internal.redis.*` settings.

For S3 storage, set `schema.history.internal.s3.region.name`, `schema.history.internal.s3.bucket.name`, and `schema.history.internal.s3.object.name`. AWS credentials use the SDK provider chain by default; static keys, custom S3 endpoints, and path-style URLs are available through `schema.history.internal.s3.*`.

For Azure Blob storage, set `schema.history.internal.azure.storage.account.container.name` and `schema.history.internal.azure.storage.blob.name`. Use `schema.history.internal.azure.storage.account.connectionstring` for a storage connection string, or provide `schema.history.internal.azure.storage.account.name` to use Azure credential-chain authentication. Set `schema.history.internal.azure.storage.account.blob.endpoint` to select a custom or sovereign-cloud endpoint.

Oracle and SQL Server connectors accept the same file, Kafka, Redis, S3, and Azure Blob schema-history settings. Oracle history includes table snapshots and mining DDL, while SQL Server history records captured table schemas; both rebuild the connector schema through the saved source offset after restart.

`ConnectWorker` receives connector plugins and factories for source writers and sink record sources. `createBuiltInConnectorRegistry()` provides Kafka Connect class names and Debezium-style flat configuration for PostgreSQL, MySQL, MariaDB, MongoDB, Oracle, and SQL Server source connectors and JDBC, MongoDB, and Elasticsearch sinks; custom plugins can be registered alongside them. It applies task reconfiguration requests by regenerating task configs and restarting the managed tasks while retaining connector offsets. `POST /connectors/{name}/restart?includeTasks=false` restarts the connector lifecycle while its active task instances continue running; in worker-group mode, send the request to the worker listed by the connector's `worker_id`. With a config store and `KafkaJsConnectWorkerGroup`, one worker owns each connector lifecycle while workers run their independently assigned task IDs from shared task configs and local plugin instances. Connectors requested in the `PAUSED` initial state start with their task gates held. Multi-worker deployments use a shared source offset store so tasks can resume from committed offsets after reassignment. `ConnectRestApi` exposes connector management on `127.0.0.1:8083` by default. By default, `ConnectWorker` uses Kafka offset storage selected by worker-level `bootstrap.servers` and `offset.storage.*` settings, including Connect-style topic creation settings. It also supports Kafka Connect's file offset store (`org.apache.kafka.connect.storage.FileOffsetBackingStore`) through `offset.storage.file.filename`, the Debezium Redis offset store, and Kafka Connect's in-memory offset store (`org.apache.kafka.connect.storage.MemoryOffsetBackingStore`). Set `createSourceOffsetStore` to provide a custom store, including application-managed storage. `KafkaJsSourceOffsetStore` persists connector-scoped offsets in a compacted Kafka topic. `KafkaJsConnectConfigBackingStore` persists connector configs, target states, and task config commits in the single-partition compacted topic format used by Kafka Connect. `KafkaJsConnectWorkerGroup` joins workers to a Kafka consumer group and assigns deterministic virtual partitions for connector and task ownership. `KafkaJsConnectStatusBackingStore` persists connector/task status and active-topic records in the compacted format used by Kafka Connect, with a partition barrier to load the complete topic snapshot before serving status queries.

The Connect REST API returns connector details, task identities, and active-topic metadata in Kafka Connect format; it exposes connector configuration definitions and validation, and supports admin logger routes through an optional `loggerControl` adapter supplied by the host logging system. The root endpoint reports the worker version and commit plus the Kafka cluster ID when available; `ConnectRestApiOptions` can supply those values for application-managed deployments.

Configure Kafka Connect configuration providers with the worker-level `workerConfig` option. The built-in registry includes `FileConfigProvider`, `DirectoryConfigProvider`, and `EnvVarConfigProvider`; add application providers through `ConfigProviderRegistry.register()`:

```ts
import { ConfigProviderClassName, ConnectWorker, createBuiltInConnectorRegistry } from 'debezium';

const registry = createBuiltInConnectorRegistry();
const worker = new ConnectWorker({
  registry,
  workerConfig: {
    'config.providers': 'file,env',
    'config.providers.file.class': ConfigProviderClassName.file,
    'config.providers.file.param.allowed.paths': '/etc/debezium',
    'config.providers.env.class': ConfigProviderClassName.env,
    'config.providers.env.param.allowlist.pattern': '^DEBEZIUM_.*',
  },
});
```

Connector and task settings can reference values with `${file:/etc/debezium/credentials.properties:database.password}` or `${env:DEBEZIUM_DATABASE_PASSWORD}`. Provider values are resolved for validation and runtime startup, and connector and task configs retain the references in Connect storage. Custom providers can return a time-to-live with their values; `config.action.reload=restart` refreshes the connector when that interval expires, and `none` keeps the running config in place. The earlier `config.reload.action` setting remains accepted for existing configurations.

Source and sink workers support Kafka Connect's `errors.tolerance`, retry timeout and backoff, log-detail, and dead-letter queue settings for transformation failures. Provide `sourceErrorReporter` or `sinkErrorReporter` to `ConnectWorker`, or `errorReporter` to an individual worker, to connect error reports and DLQ delivery to the host's logging and Kafka producer setup.

Connector configs use the Kafka Connect `transforms` list and `transforms.<alias>.type` keys to apply the registered single-message transformations to source and sink records. Predicate definitions use `predicates` with `predicates.<alias>.type`; transformations select them through `transforms.<alias>.predicate` and can invert the match with `transforms.<alias>.negate`. Built-in predicates include `TopicNameMatches`, `HasHeaderKey`, `RecordIsTombstone`, and Debezium `FieldValueMatches` for matching scalar value fields. `TransformationRegistry` includes the built-in Kafka Connect and Debezium transformations, including `TimezoneConverter`, `EnforceRecordSize`, `ExtractSchemaToNewRecord`, `GeometryFormatTransformer`, `MongoEventRouter`, `SwapGeometryCoordinates`, `ActivateTracingSpan`, and `OpenLineage`, and accepts additional named transformation and predicate factories. `ActivateTracingSpan` uses the OpenTelemetry API and accepts the Java-compatible `tracing.*` configuration. Configure `openlineage.integration.enabled` and `openlineage.integration.config.file.path` for OpenLineage transport and job metadata; the built-in emitter supports HTTP and console transports. Register an application-owned emitter with `TransformationRegistry.registerOpenLineageEmitterFactory`. `ContentBasedRouter` evaluates `topic.expression` with the built-in `jsr223.graal.js` engine; expressions receive `key`, `value`, `keySchema`, `valueSchema`, `topic`, and `header`. Debezium's scripting `Filter` uses `condition` to keep records whose expression returns `true`; `topic.regex` and `null.handling.mode` select the records it evaluates. Register additional scripting languages with `TransformationRegistry.registerScriptingEngine`. `MongoEventRouter` converts MongoDB's Extended JSON outbox document into Connect values and accepts the `collection.*` settings for event fields and payload expansion. `GeometryFormatTransformer` preserves the geometry schema while converting between WKB and EWKB; its `format` defaults to `wkb`. `SwapGeometryCoordinates` applies to Debezium Geometry values with SRIDs `4326`, `3857`, and `4269` by default; configure `srids` with a comma-separated list to choose another set. The record-size transform supports proportional truncation and a claim-check mode backed by registered `OversizedRecordStorage` providers.

The built-in `Neo4jCudConverter` SMT maps Debezium envelopes into Neo4j CUD JSON for table-backed nodes and relationships. It supports configured labels, composite IDs, relationship endpoints, property filters, delete behavior, temporal values, and `array` or `single` output modes. `Neo4jDebeziumConverter` maps Neo4j EXTENDED CDC events into Debezium envelopes, including inferred or configured relational keys, node and relationship tables, type conversion, and transaction metadata.

## S3 claim-check storage

`EnforceRecordSize` can offload selected record fields through the Java-compatible S3 storage class. Configure an S3 base path and region; AWS credentials resolve through the SDK provider chain unless both static keys are supplied.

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

The transform stores the complete serialized record and replaces selected fields with a reference containing the S3 URI, payload size, and SHA-256 digest. S3-compatible endpoints and path-style URLs can be configured with `claim.check.storage.endpoint` and `claim.check.storage.force.path.style`.

## Requirements

- Node.js 22.15 or later.
- A SQLite database file with read and write access for trigger installation and committed change-log compaction.
- PostgreSQL 10 or later for `pgoutput`, or PostgreSQL 9.4 or later for `decoderbufs`, with logical decoding enabled.
- PostgreSQL 13 or later for `read.only` incremental snapshots.
- Install the server-side `decoderbufs` output plugin when using the default or selecting `decoderbufs` explicitly.
- MySQL or MariaDB with binary logging enabled, **binlog_format=ROW**, and **binlog_row_image=FULL** for complete before and after row values. The capture account needs access to selected tables, binlog status, and the global read lock used to coordinate an initial snapshot.
- SQL Server with Change Data Capture enabled for the database and each captured table, with the CDC capture process running.
- MongoDB deployed as a replica set or sharded cluster with change streams enabled and an account that can list selected databases and collections.
- Oracle Database 12.1 or later, with archived redo logs, supplemental logging, and LogMiner access configured for the capture account.
- A PostgreSQL database created with UTF8 encoding.
- A PostgreSQL publication for `pgoutput`, with database creation privileges when `publicationAutoCreateMode` is enabled. With `decoderbufs`, table filters select tables directly from PostgreSQL catalogs. The login role needs replication and table read access.

## SQLite source connector

The SQLite connector uses Node's built-in node:sqlite API. It enables WAL mode, installs AFTER INSERT, AFTER UPDATE, and AFTER DELETE triggers on captured tables, and writes each row change to _debezium_cdc_log in the same transaction as the application change. The connector takes an initial snapshot from a consistent SQLite read transaction, then streams log rows by their monotonically increasing change_id. Committed log rows are compacted as the connector advances.

    import { SqliteSourceConnector } from 'debezium/sqlite';

    const connector = new SqliteSourceConnector({
      databaseFilePath: '/var/lib/app/app.db',
      topicPrefix: 'app',
      snapshotMode: 'initial',
      tableIncludeList: ['orders', 'customers'],
      cdcLogBatchSize: 1000,
      logCompactionThreshold: 10000,
    });

snapshotMode accepts initial (default), initial_only, always, and no_data. Table filters match SQLite table names; column filters match table.column names. The connector emits the standard Debezium envelope, uses table primary keys for event keys, produces delete tombstones by default, and publishes table schema changes to the topic prefix. SQLite column affinities map to Connect INT64, FLOAT64, STRING, and BYTES values. Configure eventConvertingFailureHandlingMode as fail, warn, or skip to select how affinity mismatches are handled.

## SQL Server source connector

The SQL Server connector uses the `mssql` package and its default pure JavaScript Tedious driver. Enable CDC for the database with `sys.sp_cdc_enable_db`, and enable it for each captured table with `sys.sp_cdc_enable_table`.

```ts
import { SqlServerSourceConnector } from 'debezium/sqlserver';

const connector = new SqlServerSourceConnector({
  connection: {
    server: 'localhost',
    database: 'inventory',
    user: process.env.SQLSERVER_USER,
    password: process.env.SQLSERVER_PASSWORD,
    options: {
      encrypt: true,
      trustServerCertificate: false,
    },
  },
  topicPrefix: 'dbserver1',
  snapshotMode: 'initial',
  snapshotIsolationMode: 'repeatable_read',
  tableIncludeList: ['inventory\\.dbo\\.(orders|customers)'],
  provideTransactionMetadata: true,
});
```

The connector emits table topics as `<topicPrefix>.<database>.<schema>.<table>` and transaction records to `<topicPrefix>.transaction`. Table filters use full-match regular expressions against `<database>.<schema>.<table>` names. Initial snapshots publish one schema-history `CREATE` record per captured table to `<topicPrefix>` before row records. On first startup, `snapshotMode: "no_data"` and the recovery modes publish table schemas without copying rows. Set `includeSchemaChanges: false` or `include.schema.changes=false` to begin those modes directly from the current CDC position. Set `includeSchemaComments: true` or `include.schema.comments=true` to include SQL Server extended-property comments.

Set `dataQueryMode` to `direct` (the default) to read CDC change tables or `function` to read through SQL Server CDC functions. `streamingFetchSize` controls the number of changes fetched per table page; its default of `0` reads each table range without a row limit. Positive values fetch multiple pages as needed and merge the results in transaction order. Kafka Connect accepts the equivalent `data.query.mode` and `streaming.fetch.size` properties.

## Oracle source connector

The Oracle connector uses node-oracledb in its default Thin mode for database metadata and snapshots. LogMiner is the default change stream; OpenLogReplicator can be selected with `connectionAdapter: 'OLR'` and a logical source, host, and port.

```ts
import { OracleSourceConnector } from 'debezium/oracle';

const connector = new OracleSourceConnector({
  connection: {
    user: process.env.ORACLE_USER,
    password: process.env.ORACLE_PASSWORD,
    connectString: 'localhost:1521/FREEPDB1',
  },
  topicPrefix: 'inventory',
  snapshotMode: 'initial',
  schemaIncludeList: ['APP'],
  tableIncludeList: ['APP\\.(CUSTOMERS|ORDERS)'],
  provideTransactionMetadata: true,
});
```

To stream through OpenLogReplicator, provide its configured logical source and network endpoint:

```ts
const olrConnector = new OracleSourceConnector({
  connection: {
    user: process.env.ORACLE_USER,
    password: process.env.ORACLE_PASSWORD,
    connectString: 'localhost:1521/FREEPDB1',
  },
  topicPrefix: 'inventory',
  connectionAdapter: 'OLR',
  openLogReplicator: { source: 'oracle-source', host: 'olr.local', port: 9000 },
});
```

The connector emits table topics as `<topicPrefix>.<schema>.<table>`, schema-history records to `<topicPrefix>`, and optional transaction records to `<topicPrefix>.transaction`. Snapshot and live table DDL publish `CREATE`, `ALTER`, `DROP`, and `TRUNCATE` history records. Snapshot records include Oracle table DDL, column type and default metadata, primary keys, identity and virtual-column flags, and optional comments. Schema history is enabled by default; set `includeSchemaChanges: false` or `include.schema.changes=false` to disable it. Set `includeSchemaComments: true` or `include.schema.comments=true` to include table and column comments. `decimalHandlingMode` and `decimal.handling.mode` accept `precise` (default), `string`, and `double`; `intervalHandlingMode` and `interval.handling.mode` accept `numeric` (default, microseconds) and `string` (ISO 8601). Native Oracle JSON columns use the Debezium JSON logical schema. `snapshotMode` accepts `initial` (default), `initial_only`, `always`, `no_data`, `recovery`, and `when_needed`. The `no_data` and `recovery` modes publish schema records without copying table rows; `recovery` then starts mining from the current SCN. `when_needed` snapshots on first startup and refreshes if the saved SCN is older than the available redo range. `transactionSnapshotBoundaryMode` defaults to `skip`; set it to `transaction_view_only` to resume transactions that are active when the snapshot SCN is captured. `logMiningBufferTrackStartTimestamp` and `logMiningBufferTrackCommitTimestamp` default to `true` and include transaction timing in source metadata. `snapshotFetchSize` controls snapshot page size; `logMiningPollIntervalMs` controls the wait between mining passes.

Kafka Connect also accepts `database.url` with an Oracle JDBC URL, TNS alias, Easy Connect string, or connect descriptor. JDBC service URLs and SID URLs are translated to node-oracledb connection strings. Set `database.dbname` and `database.user` with either connection form. When `database.url` is absent, configure `database.hostname` and the connector uses Java's default listener port, `1528`. Set `database.connection.adapter=OLR` with `openlogreplicator.source`, `openlogreplicator.host`, and `openlogreplicator.port` to stream through OpenLogReplicator. `query.fetch.size` defaults to `10,000` buffered rows per query; set it to `0` to use the driver default. `snapshot.fetch.size` independently controls the number of rows in each snapshot page. `database.query.timeout.ms` defaults to 600,000 milliseconds per database operation; set it to `0` to allow long-running operations.

`snapshotMode` accepts `initial` (default), `initial_only`, `no_data`, `always`, `never`, `recovery`, `when_needed`, and `when_needed_no_data`. `recovery` starts at the current CDC position. `when_needed` snapshots on first startup and refreshes when the saved LSN is no longer available in any captured table. `when_needed_no_data` starts at the current position on first startup and resets to the current position if CDC retention passes the saved LSN. `snapshotIsolationMode` accepts `repeatable_read` (default), `snapshot`, `read_committed`, `read_uncommitted`, and `exclusive`. Enable `ALLOW_SNAPSHOT_ISOLATION` on the database when selecting `snapshot`. `dataQueryMode` selects `direct` CDC-table queries (default) or CDC query functions. `snapshotFetchSize` defaults to 1,000 rows. `maxTransactionsPerIteration` defaults to 500 complete transactions; set it to `0` to read through the current CDC LSN in one iteration.

## MongoDB source connector

The MongoDB source connector captures replica-set and sharded-cluster change streams and publishes collection records under `<topicPrefix>.<database>.<collection>`. Configure `signalDataCollection` to accept standard Debezium signal records and run incremental snapshots while streaming continues. TLS connections accept JKS or PKCS12 files through `mongodb.ssl.keystore` and `mongodb.ssl.truststore`, with optional passwords and store types. Set `mongodb.authentication.class` to a registered provider name; the Java default class name selects built-in `mongodb.user` and `mongodb.password` handling, and `mongoAuthProviderRegistry` on `createBuiltInConnectorRegistry` accepts application providers. Set `cursor.pipeline` to a JSON array of MongoDB aggregation stages; `cursor.pipeline.order` supports `internal_first` (default), `user_first`, and `user_only` ordering. `cursor.oversize.handling.mode` supports `fail` (default), `skip` with a positive `cursor.oversize.skip.threshold` in bytes, and `split`; split mode reassembles events and uses the final fragment's resume token on MongoDB 6.0.9 or newer. `filters.match.mode` supports anchored, case-insensitive `regex` matching (default) and exact `literal` matching. `skipped.operations` accepts `r`, `c`, `u`, `d`, `t`, or `none`; it defaults to `t`. Set `snapshot.collection.filter.overrides` to select namespaces and provide `snapshot.collection.filter.overrides.<database>.<collection>` JSON queries to filter initial snapshot documents.

```ts
import { MongoDbSourceConnector } from 'debezium/mongodb';

const connector = new MongoDbSourceConnector({
  connectionString: process.env.MONGODB_URI!,
  topicPrefix: 'inventory',
  snapshotMode: 'initial',
  signalDataCollection: 'inventory.debezium_signal',
  incrementalSnapshotChunkSize: 1024,
  incrementalSnapshotWatermarkingStrategy: 'insert_insert',
});
```

Insert a document in the configured signal collection with `type: "execute-snapshot"` and a `data` JSON string containing `data-collections`, such as `{"data-collections":["inventory.orders"]}`. The connector scans matching collections in `_id` order, emits watermark events to reconcile streamed changes with snapshot rows, and persists chunk progress in source offsets. Standard `pause-snapshot`, `resume-snapshot`, and `stop-snapshot` signals control queued snapshot work. Set `incrementalSnapshotChunkSize` to choose the scan size and `incrementalSnapshotWatermarkingStrategy` to `insert_insert` or `insert_delete`.

## MongoDB sink connector

MongoDbSinkConnector applies Debezium change records to MongoDB collections through ordered bulk writes. It converts schema-aware Connect values and BSON payloads, resolves collection names from Kafka topics, and uses record keys, values, headers, or Kafka coordinates for document identity.

Configure mongodb.connection.string and sink.database for the target. Set primary.key.mode to choose record keys, values, headers, Kafka coordinates, or generated identifiers. Set delete.enabled and truncate.enabled to apply matching delete and truncate events.

The collection.name.format setting defaults to a topic placeholder with periods replaced by underscores, and supports source fields from Debezium envelopes. Configure primary.key.fields to select key fields, field.include.list or field.exclude.list to filter document fields, and batch.size to control bulk write groups. buffer.mode accepts deduplication and passthrough.

Applications can provide collectionNamingStrategy and columnNamingStrategy callbacks to MongoDbSinkConnector when they use application-specific naming rules.

## JDBC sink connector

`JdbcSinkConnector` writes decoded Kafka Connect records to relational tables through PostgreSQL, MySQL/MariaDB, SQL Server, or Oracle Node drivers. The connector resolves Debezium envelopes, flattened records, keys, and tombstones, buffers up to `batch.size` records, and commits database writes before the worker advances Kafka offsets.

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

Configure `connection.cloud.id` instead of `connection.url` for Elastic Cloud. Basic authentication, API keys, bearer tokens, and CA certificate verification are available under `connection.*`. `primary.key.mode` accepts `none`, `kafka`, `record_key`, `record_value`, and `record_header`; use `primary.key.fields` for composite IDs derived from values or headers. Value and header IDs require `document.id.non.key.ordering=last_write_wins` to make the cross-partition ordering choice explicit. `event.format` accepts `auto`, `debezium`, or `plain`; `tombstone.mode` accepts `auto`, `ignore`, `delete`, or `fail`. `write.method` accepts `upsert`, `index`, `create`, or `update`, with optional per-operation overrides. Truncate handling is configured with `truncate.mode` and an explicit `truncate.allowed.resources` list for destructive modes. `DebeziumServer` can select the same sink with `debezium.sink.type=elasticsearch` and connector settings under `debezium.sink.elasticsearch.*`.

Set PostgreSQL's logical replication settings and restart the server when they change. After login, the connector sets each session to UTF8 client encoding, `DateStyle=ISO,YMD` for consistent date and timestamp text, and `extra_float_digits=1` for precise floating-point text:

```conf
wal_level = logical
max_replication_slots = 4
max_wal_senders = 4
```

Create a role and publication for the tables to capture:

```sql
CREATE ROLE debezium LOGIN REPLICATION PASSWORD 'replace-me';
GRANT CONNECT ON DATABASE app TO debezium;
GRANT USAGE ON SCHEMA public TO debezium;
GRANT SELECT ON TABLE public.orders TO debezium;
CREATE PUBLICATION app_publication FOR TABLE public.orders;
```

Grant `SELECT` on every table in the publication. Tables without a primary key can use `REPLICA IDENTITY FULL` when updates and deletes need their previous row values.

## CLI

Install the package and create a JSON configuration file:

```sh
npm install debezium
```

To enable the Apache Pulsar Server sink, install its native client alongside the package:

```sh
npm install pulsar-client
```

```json
{
  "connection": {
    "database": "app"
  },
  "slotName": "app_slot",
  "publicationName": "app_publication",
  "topicPrefix": "app",
  "snapshotMode": "initial",
  "provideTransactionMetadata": true
}
```

The connection accepts the standard `PGHOST`, `PGPORT`, `PGUSER`, and `PGPASSWORD` environment variables. The database name stays in the JSON configuration. PostgreSQL connection attempts time out after 10 seconds by default; set `connectionTimeoutMillis` to `0` to wait indefinitely.

The runner checks top-level and PostgreSQL connection field names while loading the configuration, before it opens the output file.

`slotName` uses lowercase letters, digits, and underscores, as required by PostgreSQL replication slots.

`pluginName` selects `pgoutput` or `decoderbufs` and defaults to `decoderbufs`, matching Debezium's PostgreSQL connector. Install `decoderbufs` on the PostgreSQL server before using the default or selecting it explicitly. Both plugins feed the same transaction, event, and checkpoint pipeline.

Set `slotStreamParams` or Kafka Connect's `slot.stream.params` to pass semicolon-separated `key=value` options to the logical decoding plugin. Malformed entries are logged and skipped.

`slotMaxRetries` and `slotRetryDelayMs` control retries when starting the replication stream. They default to `6` retries and a 10,000 ms delay, matching Debezium's PostgreSQL settings. The separate `reconnect` settings control backoff after streaming has started.

`statusUpdateIntervalMs` or Kafka Connect's `status.update.interval.ms` controls replication status updates during streaming. It defaults to 10,000 ms.

`lsnFlushMode` or Kafka Connect's `lsn.flush.mode` selects how PostgreSQL replication progress is confirmed. It defaults to `connector`, which confirms persisted offsets; `manual` leaves slot confirmation to external operations; `connector_and_driver` also enables driver keepalive flushing. The deprecated `flushLsnSource` or `flush.lsn.source` setting maps `true` to `connector` and `false` to `manual`. Set `lsnFlushTimeoutMs` and `lsnFlushTimeoutAction` (Connect: `lsn.flush.timeout.ms` and `lsn.flush.timeout.action`) to choose the flush wait limit and whether a timeout fails, warns, or continues.

`publicationName` accepts PostgreSQL quoted identifiers, including spaces and punctuation, up to 63 UTF-8 bytes. The connector quotes it when creating or synchronizing publications for `pgoutput`.

`publicationAutoCreateMode` defaults to `all-tables`, which creates a missing publication for every table when using `pgoutput`. Set it to `disabled` to use an existing publication, `filtered` to create a missing publication from `tableIncludeList` or `tableExcludeList` and synchronize existing table publications to those filters while preserving row filters and explicit column lists on retained tables, or `no-tables` to create a missing empty publication for logical-message capture. Existing publications in `all-tables` and `no-tables` modes are used as configured. Grant `CREATE` on the database for publication creation; filtered mode also needs ownership of matching tables to create or synchronize membership, and `all-tables` requires superuser privileges.

Set `publishViaPartitionRoot` or Kafka Connect's `publish.via.partition.root=true` to have PostgreSQL report partitioned table changes through their partition root when the connector creates a publication. The default is `false`.

Set `replicaIdentityAutosetValues` or Kafka Connect's `replica.identity.autoset.values` to apply per-table replica identity settings to captured tables at startup. Use comma-separated entries such as `public.orders:FULL,public.audit:INDEX audit_replica_idx`; supported values are `DEFAULT`, `FULL`, `NOTHING`, and `INDEX <index-name>`. PostgreSQL applies these settings with `ALTER TABLE`, so the connector account needs ownership of the matching tables.

```sh
PGHOST=localhost PGUSER=debezium PGPASSWORD=replace-me \
  npx debezium-ts --config ./debezium.json
```

By default, the runner appends records to `./debezium-events.ndjson` and stores offsets in `./debezium-offset.json`. Set `outputPath` and `checkpointPath` in the configuration, or override them with `--output` and `--checkpoint`. The runner resolves checkpoint and output paths before locking, so symlink aliases share the same lock and output identity. The output file is reserved to one running process, and locks left by stopped processes on the same host are reclaimed automatically. The CLI reports snapshot, durable LSN, streaming, and reconnect progress to stderr.

Use `snapshotMode: "no-data"` to publish table schemas on first startup without copying rows, then begin the replication stream from the new slot. Set `includeSchemaChanges: false` to skip schema records and begin streaming directly. Set `tombstonesOnDelete` to `false` to omit delete tombstones. Transaction metadata is enabled with `provideTransactionMetadata`.

Use `snapshotMode: "when-needed"` to take a snapshot on first startup and refresh table state when the saved WAL position is unavailable or its slot is missing, including when that state is detected as streaming starts. You can select this mode when resuming an existing checkpoint. Before replacing an existing slot, the connector confirms that it belongs to this source and is inactive. A new snapshot also replaces an inactive matching slot when no checkpoint is available.

Use `snapshotMode: "always"` to take a fresh initial snapshot every time the connector starts, then stream from that snapshot's consistent LSN.

Use `snapshotMode: "initial-only"` to complete an initial snapshot and return with its slot and checkpoint saved. A subsequent run with the same configuration resumes streaming from the saved LSN.

`snapshotIsolationMode` selects the PostgreSQL transaction isolation level for table snapshots. It defaults to `serializable`. Set it to `repeatable-read`, `read-committed`, or `read-uncommitted` for those PostgreSQL isolation semantics. The `serializable` and `repeatable-read` modes import the replication slot's exported snapshot; `read-committed` modes read each table from the state visible when its scan starts. PostgreSQL treats `read-uncommitted` as `read-committed`.

`snapshotBatchSize` defaults to 10,240 rows per fetch, matching the PostgreSQL connector's Debezium default.

Set `snapshotDelayMs` to wait before each new snapshot begins. The delay defaults to `0` and can stagger snapshots when several connectors start together.

Set `tableIncludeList` and `snapshotIncludeCollectionList` together to snapshot only a subset of tables while continuing to stream every table selected by `tableIncludeList`. Snapshot patterns match fully qualified `schema.table` names and use full-name regular-expression matching. The snapshot list applies to initial, initial-only, always, and when-needed snapshots; it does not change streaming selection.

For logical-message-only capture, create an empty publication such as `CREATE PUBLICATION app_messages;`. An initial snapshot completes without table records, and the connector continues with logical decoding messages.

Set `skipMessagesWithoutChange` to `true` to omit updates that leave all selected value columns unchanged on `REPLICA IDENTITY FULL` tables. Key changes remain emitted; the default is `false`.

`binaryHandlingMode` controls PostgreSQL `BYTEA` values in snapshots and streamed records, including array elements and domains. It defaults to `bytes`, preserving `Buffer` values for custom sinks; the JSON Lines sink serializes binary values as Base64. Set it to `base64`, `base64-url-safe` (without padding), or `hex` to emit strings. Binary arrays with catalog-resolved element types are decoded as nested arrays and use the matching element conversion. Keep the mode consistent when resuming a checkpoint.

`pgoutputDataFormat` controls PostgreSQL row values in the replication stream. It defaults to `text`, matching PostgreSQL and Debezium defaults. Set it to `binary` to request binary transfer for types with a PostgreSQL binary sender; the connector applies its binary converters and preserves unsupported binary values as `Buffer`s. Relation metadata refreshes as schemas change, and streamed text values use the current type mappings. Range and multirange types resolve their subtype from PostgreSQL catalogs and convert supported values to range strings, including when nested in arrays or domains. This option requires PostgreSQL 14 or later. Snapshots continue to use PostgreSQL's SQL text results, so custom types without a binary converter can have different representations in snapshots and streams. The selected format is stored in checkpoint identity.

`pgoutputOrigin` controls which changes PostgreSQL includes in the replication stream. It defaults to `any`, which includes changes regardless of their origin. Set it to `none` to receive only changes without a replication origin, which can help prevent loops in cascaded replication. This option is available on PostgreSQL 16 and later, and is stored in checkpoint identity.

Set `offsetMismatchStrategy` or Kafka Connect's `offset.mismatch.strategy` to reconcile the saved checkpoint with the replication slot. It defaults to `no_validation`. `trust_offset` preserves the saved checkpoint and reports a mismatch if the slot has moved past it; when PostgreSQL permits, it advances a lagging slot to the checkpoint. `trust_slot` moves the checkpoint forward to the slot position when the slot is ahead, skipping changes between those positions. `trust_greater_lsn` uses the higher position and advances a lagging slot when possible. `no_validation` preserves the saved checkpoint without comparing the two positions.

Set `dropSlotOnStop` or Kafka Connect's `slot.drop.on.stop` to remove the logical replication slot during orderly shutdown when the next run will create a fresh slot; it defaults to `false`. Set `slotFailover` to `true` on PostgreSQL 17 or later to create a failover-enabled logical replication slot that synchronizes to standbys; `slotFailover` defaults to `false`. The connector verifies it is connected to a primary and confirms the slot's failover flag when resuming. Checkpoints include the PostgreSQL system identifier so capture can resume against the same cluster through a new primary address. The standby needs a physical replication slot configured through `primary_slot_name`, `hot_standby_feedback = on`, `sync_replication_slots = on`, and a valid `dbname` in `primary_conninfo`. On the primary, add that physical slot to `synchronized_standby_slots` so logical decoding waits for the standby to receive the WAL. Slot synchronization is asynchronous, so before a planned promotion verify that the connector's logical slot is ready on the candidate standby: `synced` is true, `temporary` is false, and `invalidation_reason` is null in `pg_replication_slots`. See the [PostgreSQL failover guide](https://www.postgresql.org/docs/17/logical-replication-failover.html) and [replication settings](https://www.postgresql.org/docs/17/runtime-config-replication.html) for topology configuration.

`intervalHandlingMode` defaults to `numeric`, which emits approximate microseconds using an average month of `365.25 / 12` days. Set it to `string` to emit exact ISO duration strings in the form `P<years>Y<months>M<days>DT<hours>H<minutes>M<seconds>S`. The selected representation applies to scalar intervals, arrays, and domains in snapshots and streamed records.

`decimalHandlingMode` defaults to `precise`, which represents finite `NUMERIC`/`DECIMAL` values as `{ scale, value }`, where `value` is the unscaled integer in a signed big-endian `Buffer`. The JSON Lines sink encodes this byte value as Base64. PostgreSQL `MONEY` values use the same representation with a fixed scale controlled by `moneyFractionDigits`, which defaults to `2` and accepts integers from `0` to `10`; precise MONEY values round half-up to that scale. The connector reads the database's `lc_monetary` setting to convert localized MONEY text into canonical decimal values. Set `decimalHandlingMode` to `string` to preserve exact decimal text for NUMERIC/DECIMAL and emit canonical decimal text for MONEY, or to `double` to use JavaScript numbers; values outside JavaScript's finite range remain exact text. The selected mode and MONEY scale apply to scalar values, arrays, and domains in snapshots and streamed records, and are stored in checkpoint identity. Special NUMERIC/DECIMAL values remain strings.

PostgreSQL `pg_lsn` values use the canonical uppercase `X/XXXXXXXX` notation in snapshots and streamed records. The same conversion applies to `pg_lsn` arrays and domains, including binary replication values.

PostgreSQL `ENUM` values use their label strings in text and binary replication formats. Enum arrays and domains use the same label conversion.

PostgreSQL `XML` and `CITEXT` values use their string representations in text and binary replication formats. The same conversion applies to arrays and domains.

PostgreSQL `INET`, `CIDR`, `MACADDR`, and `MACADDR8` values use PostgreSQL-compatible address strings in text and binary replication formats. The same conversion applies to arrays and domains.

PostgreSQL's built-in range and multirange values use their canonical string representation in binary replication formats. This includes `int4range`, `int8range`, `numrange`, `tsrange`, `tstzrange`, and `daterange`, their multirange types, arrays, and domains.

Native PostgreSQL geometric values use structured representations in snapshots and streams. Points contain x and y; lines contain a, b, and c; circles contain a center point and radius; boxes, line segments, paths, and polygons contain WKB, a null SRID, and a type extension. Path values also preserve whether the path is closed. Arrays and domains use the corresponding geometric representation.

PostGIS `geometry` and `geography` values use `{ wkb, srid }` objects in snapshots and streams. `wkb` contains the PostGIS EWKB bytes and `srid` contains the coordinate reference system identifier when present. The same representation applies to all EWKB geometry types and dimensions, including arrays and domains. Schema-aware PostgreSQL Connect records expose them as Debezium logical structs. Native PostgreSQL `point`, `circle`, and infinite `line` values use their corresponding Debezium logical schemas; `box`, `lseg`, `path`, and `polygon` values use Geometry structs with native type metadata in `extensions`.

PostgreSQL `TSVECTOR` values use their normalized lexeme string in snapshots and streams, preserving positions and weights. Arrays and domains use the same string representation.

PostgreSQL `TSQUERY` values use PostgreSQL's canonical query expression string in snapshots and streams, preserving operand weights, prefix matches, and phrase distances. Arrays and domains use the same representation.

PostgreSQL `jsonpath` values use their SQL/JSON path expression string in snapshots and streams. Binary replication values discard the format version byte before conversion. Arrays and domains use the same string representation.

PostgreSQL `pg_node_tree` values use the server's node-tree text representation in snapshots and streams, including binary replication.

PostgreSQL `pg_snapshot` values use the canonical `xmin:xmax:xip_list` string in snapshots and streams. Arrays and domains use the same representation.

Legacy PostgreSQL `txid_snapshot` values use their canonical `xmin:xmax:xip_list` string in snapshots and streams, including arrays and domains.

PostgreSQL `xid` and `cid` values use numbers, `xid8` values use `bigint`, and `tid` values use PostgreSQL's `(block,offset)` string. These representations apply to snapshots and streams, including arrays and domains.

PostgreSQL `int2vector` and `oidvector` values use arrays of numbers in snapshots and streams. Arrays of these types and domains use the same element representation.

PostgreSQL `refcursor` values use portal-name strings in snapshots and streams. Arrays and domains use the same representation.

PostgreSQL `ltree` extension values use their label path as a string in snapshots and streams. Arrays and domains use the same representation.

The pgvector `vector` and `halfvec` types use arrays of numbers. `sparsevec` values use `{ dimensions, vector }`, where `vector` maps one-based indices to nonzero values. These representations apply to snapshots and streams, including arrays and domains.

`tableIncludeList` and `tableExcludeList` accept arrays of regular-expression strings that match fully qualified `schema.table` names; they are mutually exclusive. Patterns are full-name matches. The selected filter applies to both the initial snapshot and streamed row records within the PostgreSQL publication. For partitioned tables, matches follow the relation name PostgreSQL publishes: the partition root when `publish_via_partition_root` is enabled and the leaf partition by default. `columnIncludeList` and `columnExcludeList` accept mutually exclusive arrays of regular-expression strings that match `schema.table.column` names. They filter fields in `before` and `after` values for snapshots and streaming while event keys retain their selected primary or unique key columns. `snapshotBatchSize` controls rows per snapshot fetch. `snapshotLockingMode` defaults to Debezium's `none` mode; set it to `shared` to hold PostgreSQL `ACCESS SHARE` locks on published tables while snapshot metadata and rows are read. These locks allow normal row writes. `snapshotLockTimeoutMs` controls the maximum wait to acquire each lock and defaults to 10,000. `maxTransactionEvents` limits row, truncate, and transactional logical-message events per source transaction and defaults to 100,000. `maxTransactionBytes` caps the complete encoded batch, including transaction boundaries, tombstones, and heartbeat records, and defaults to 64 MiB. `unavailableValuePlaceholder` sets the value for unchanged PostgreSQL TOAST columns and defaults to `__debezium_unavailable_value`; a `hex:` prefix supplies a byte value that the JSON Lines sink writes as base64. `hstoreHandlingMode` defaults to `json`, which emits HSTORE values as JSON strings; set it to `map` for key-value objects or `raw` for PostgreSQL's text representation. The selected mode applies to text and binary values, arrays, and domains, and is stored in checkpoint identity. Set `raw` to continue a checkpoint created before HSTORE conversion was configured. Set `heartbeatIntervalMs` to a positive number to emit heartbeat records after the interval elapses between observed committed WAL changes; it defaults to `0` (disabled). Records use the topic `<heartbeatTopicPrefix>.<topicPrefix>`, where `heartbeatTopicPrefix` defaults to `__debezium-heartbeat`, a `{ serverName: topicPrefix }` key, and a `{ ts_ms }` value. Transient network and PostgreSQL availability errors during startup and streaming use exponential backoff with a one-second initial delay; an interrupted initial snapshot restarts from the beginning. Serialization failures (`40001`) and deadlocks (`40P01`) also retry using this policy and restart an interrupted snapshot from the beginning. Streaming backoff resets after a stream has run for 60 seconds. PostgreSQL configuration, permission, TLS certificate, and protocol errors surface immediately. Set `reconnect.initialDelayMs`, `reconnect.maxDelayMs`, and `reconnect.maxRetries` to tune retry behavior.

`messagePrefixIncludeList` and `messagePrefixExcludeList` accept mutually exclusive arrays of anchored regular expressions that select logical decoding message prefixes. The filter applies to transactional and non-transactional messages, and transaction metadata counts only emitted messages.

`TimescaleDb` maps internal chunk topics to hypertable topics and continuous aggregate topics using the TimescaleDB catalog. Configure it with `schema.list` (default `_timescaledb_internal`), `target.topic.prefix` (default `timescaledb`), and transform-scoped `database.hostname`, `database.dbname`, and database authentication settings.

FieldToEmbedding adds a Debezium FloatVector from a string field path. Configure field.source and optionally field.embedding; when field.embedding is omitted, the record value becomes the vector. The built-in OpenAI provider uses openai.api.key, openai.model.name, and the Java-compatible timeout and base URL settings. Register another provider with TransformationRegistry.registerEmbeddingModelFactory.

## TypeScript API

### MySQL and MariaDB

Create a source connector with a replication client ID that differs from the source server's **server_id**:

~~~ts
import { MySqlSourceConnector } from 'debezium/mysql';

const connector = new MySqlSourceConnector({
  connection: {
    host: 'localhost',
    port: 3306,
    user: 'debezium',
    password: 'replace-me',
    database: 'inventory',
  },
  serverId: 54001,
  topicPrefix: 'fulfillment',
});
~~~

Use **MariaDbSourceConnector** from **debezium/mariadb** for MariaDB. The first run takes a consistent snapshot by default, then streams from its captured binlog position. Snapshot records use the Debezium `read` operation and carry resumable snapshot markers. Later runs resume from the last acknowledged snapshot marker, GTID set, or binlog file and position. `snapshotMode` accepts `initial` (default), `initial_only`, `always`, `no_data`, `when_needed`, `recovery`, and `never`; `initial_only` completes the snapshot and stops, while `always` takes a fresh snapshot at each start. `when_needed` snapshots on first startup and refreshes from a new consistent position if the saved position has been purged. `recovery` uses the saved binlog position when available, or starts from the current position for a new connector, without taking a data snapshot. Set `ignoreGtidOnRecovery: true` to resume from the saved binlog file and position instead of its GTID set. `never` is an alias for `no_data`. Set `provideTransactionMetadata: true` to emit BEGIN/END records to `<topicPrefix>.transaction` and transaction blocks on change events. Schema-change records are enabled by default and use `<topicPrefix>`; set `includeSchemaChanges: false` or `include.schema.changes=false` to disable them. Snapshot table schemas and recognized `CREATE`, `ALTER`, `DROP`, and database DDL records include source and table metadata. Tune `snapshotFetchSize` to control rows fetched per query. Each committed binlog transaction is sent as a batch through the shared engine, server, or Connect source worker APIs.

Enable incremental snapshots with a fully qualified signal table. The table contains `id`, `type`, and `data` columns, and its changes are read from the binlog:

~~~ts
const incrementalConnector = new MySqlSourceConnector({
  connection: { host: 'localhost', user: 'debezium', password: 'replace-me', database: 'inventory' },
  serverId: 54001,
  topicPrefix: 'fulfillment',
  signalDataCollectionList: ['inventory.debezium_signal'],
  incrementalSnapshotChunkSize: 1024,
  incrementalSnapshotWatermarkingStrategy: 'insert_insert',
});
~~~

Insert an `execute-snapshot` signal with an `INCREMENTAL` type and `data-collections` patterns such as `inventory[.]orders`:

~~~sql
INSERT INTO inventory.debezium_signal (id, type, data)
VALUES ('orders-snapshot-1', 'execute-snapshot', '{"type":"INCREMENTAL","data-collections":["inventory[.]orders"]}');
~~~

The connector scans rows by primary key, or by the requested `surrogate-key`, and reconciles concurrent binlog changes between the open and close watermarks. The standard `pause-snapshot`, `resume-snapshot`, and `stop-snapshot` signal actions control the scan. `incrementalSnapshotWatermarkingStrategy` accepts `insert_insert` (default) or `insert_delete`; `incrementalSnapshotChunkSize` defaults to 1024.

Set binlog.metadata.based.schema=true, or binlogMetadataBasedSchema: true in the TypeScript API, to reconstruct streaming column schemas and primary keys from each TABLE_MAP event. This mode requires binlog_row_metadata=FULL. Captured tables need a primary key in the metadata unless message.key.columns supplies one. The default is false. message.key.columns accepts semicolon-separated table-pattern:column[,column...] rules and applies them to snapshot and streaming record keys.

### MongoDB

Create a connector for a replica set or sharded cluster. The client-level change stream captures the configured scope, while collection filters select emitted topics:

~~~ts
import { MongoDbSourceConnector } from 'debezium/mongodb';

const connector = new MongoDbSourceConnector({
  connectionString: 'mongodb://localhost:27017/?replicaSet=rs0',
  topicPrefix: 'fulfillment',
  databaseIncludeList: ['inventory'],
  snapshotFetchSize: 1_000,
});
~~~

The first run snapshots selected collections and then streams from its captured change-stream position. Offsets preserve BSON resume tokens; `snapshotMode` accepts `initial` (default), `initial_only`, `always`, `no_data`, `when_needed`, and `never`. `captureScope` selects `deployment` (default), `database`, or `collection`; set `captureTarget` to a database name for database scope or `database.collection` for collection scope. `postImageMode` selects `off`, `lookup` (default), `post_image`, or `post_image_required`; `preImageMode` selects `off`, `when_available`, or `required`. The Connect config path accepts Java-compatible `capture.mode.post.image`, `capture.mode.pre.image`, and `json.serialization.mode` properties, including legacy `capture.mode` combinations. `jsonSerializationMode` accepts `legacy`, `strict`, `extended`, `canonical`, and `relaxed`; `fullDocumentBeforeChange` remains available for existing TypeScript configurations. `MongoToRelationalMapper` converts Extended JSON before/after values into shared Connect struct schemas. Configure `schema.mapping.<database>.<collection>` with a JSON field mapping to select fixed output fields and BSON types, or use inferred schemas for the full document. `json.output.mode` selects input-preserving or canonical Extended JSON for fields mapped as `io.debezium.data.Json`.

The shared data API exposes Connect-style schemas and schema-validated structs. Use it to describe keys, row values, and Debezium envelopes:

```ts
import { Schema, Struct } from 'debezium/connect';

const orderSchema = Schema.struct([
  { name: 'id', schema: Schema.INT64_SCHEMA },
  { name: 'status', schema: Schema.primitive('string', { optional: true }) },
], { name: 'app.orders.Value' });

const order = new Struct(orderSchema)
  .put('id', 42n)
  .put('status', 'created')
  .validate();
```

Connect converters are exported from `debezium/connect` and the package root. `StringConverter` supports configurable character encodings, `ByteArrayConverter` passes through byte values, `SimpleHeaderConverter` infers common header value types, and `JsonConverter` provides schema-aware JSON conversion. `AvroConverter` supports Confluent-compatible Schema Registry subject registration and lookups, Confluent wire framing, Connect schemas and defaults, exact 64-bit integers, and topic, record, and topic-record subject naming. `ProtobufConverter` supports Schema Registry registration and reference resolution, Protobuf message indexes, Connect structs and nested values, and exact signed 64-bit integers. `JsonSchemaConverter` supports Confluent wire framing, Registry references, Connect schema metadata, optional fields and defaults, maps, unions, decimal formats, and exact 64-bit integers. These registry converters accept `schema.registry.url` or `apicurio.registry.url` for Confluent-compatible Schema Registry APIs. Registry-backed conversion uses the asynchronous `fromConnectDataAsync` and `toConnectDataAsync` methods; KafkaJS source and sink adapters and the Embedded Engine route through those methods automatically. Debezium's `io.debezium.converters.ByteArrayConverter` and `BinaryDataConverter` support a configured `delegate.converter.type` for non-byte payloads. `CloudEventsConverter` emits structured CloudEvents 1.0 JSON for the six built-in source connector types, including generated source-specific event IDs, Debezium source and transaction extensions, configurable header-sourced attributes, and Connect schema/payload JSON data when enabled. Its Avro data path uses the registered Avro converter; set `data.serializer.type=avro` and the registry URL in the CloudEvents converter settings. `ConverterRegistry` resolves Java Kafka Connect class names and supports custom converter factories. `createConnectConverterSet` reads `key.converter`, `value.converter`, `header.converter`, and their prefixed settings for the KafkaJS source and sink adapters; its default header converter is `SimpleHeaderConverter`.

### Relational custom converters and column mappings

MySQL, MariaDB, PostgreSQL, Oracle, and SQL Server apply a shared relational conversion pipeline to row fields and keys. Configure converter aliases with `converters` and `custom.converter.<alias>.type`; alias-scoped settings are passed to `configure()` without the prefix. A type can name a registered TypeScript factory or an ESM module whose default export (or named `CustomConverter` export) implements `configure()` and `converterFor()`:

The built-in custom converter registry includes Java-compatible `io.debezium.connector.binlog.converters.TinyIntOneToBooleanConverter` (also available under the MySQL class name) and `ZeroDateFallbackConverter`, plus Oracle `NumberOneToBooleanConverter` and `RawToStringConverter`. The binlog converters map selected `TINYINT(1)` columns to booleans and replace zero `DATE`, `DATETIME`, and `TIMESTAMP` values with configured fallbacks. `ZeroDateFallbackConverter` accepts `target.types`, `selector`, `fallback.date`, `fallback.datetime`, and `fallback.timestamp`; use `column.<database>.<table>.<column>.fallback` for a column-specific value. Blank or `NULL` fallback settings emit null and make the converted schema optional. Oracle `RawToStringConverter` accepts a `charset` setting, defaulting to UTF-8.

```ts
import { SchemaBuilder } from 'debezium/connect';
import { CustomConverterFactoryRegistry } from 'debezium/relational';
import { createBuiltInConnectorRegistry } from 'debezium';

const customConverterFactoryRegistry = new CustomConverterFactoryRegistry().register(
  'trim-string',
  () => ({
    configure() {},
    converterFor(column, registration) {
      if (column.jdbcType() === 12) {
        registration.register(SchemaBuilder.string(), (value) =>
          typeof value === 'string' ? value.trim() : value);
      }
    },
  }),
);

const registry = createBuiltInConnectorRegistry({ customConverterFactoryRegistry });
```

Pass this registry as `registry` to `DebeziumEngine.builder` to use the registered factory. Set `converters: 'trim'` with `'custom.converter.trim.type': 'trim-string'` in the connector config. For an ESM module, set the type to its resolvable package or module specifier. Converter metadata includes column name, collection, JDBC and native types, length, scale, optionality, default value, charset, and comment.

Column mappings use Java-compatible properties such as `column.truncate.to.<N>.chars`, `column.mask.with.<N>.chars`, `column.mask.hash.<algorithm>.with.salt.<salt>`, and `column.mask.hash.v2.<algorithm>.with.salt.<salt>`. `column.propagate.source.type` and `datatype.propagate.source.type` add source type, length, scale, column name, and comment to schema parameters. Each property value accepts comma-separated, case-insensitive regular-expression selectors, with `\,` to include a comma in one selector. Column selectors match fully qualified collection and column names, and datatype selectors match collection and source type names. A custom converter first produces the field schema and value, after which the configured column mapper is applied.

Build an embedded engine from a registered connector name. The builder uses in-memory offsets by default; pass a `FileSourceOffsetStore`, `RedisSourceOffsetStore`, or another `SourceOffsetStore` with `withOffsetStore` when offsets should persist between runs, then close that store after the engine stops. `RedisSourceOffsetStore.fromConfig(config, connectorName)` reads Java-compatible `offset.storage.redis.*` properties and uses the `metadata:debezium:offsets` hash by default:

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

`DebeziumServer.builder` resolves `debezium.sink.type` through `DebeziumServerSinkRegistry`. The built-in registry includes the Java-compatible `jdbc`, `kafka`, `http`, `kinesis`, `sqs`, `sns`, `pubsub`, `pulsar`, `qdrant`, `redis`, `nats-jetstream`, `rabbitmq`, `rabbitmqstream`, `infinispan`, and `eventhubs` sink names; register additional sink factories with the same API. The KafkaJS Server sink and source writer accept producer interceptors through `KafkaProducerInterceptorRegistry`; configure `debezium.sink.kafka.producer.interceptor.classes=io.debezium.tracing.DebeziumTracingProducerInterceptor` to extract trace context from Kafka headers and publish traced records.

The Redis sink writes events to Redis Streams. Set `debezium.sink.type` to `redis` and configure `debezium.sink.redis.address` as a `host:port` pair. `debezium.sink.redis.message.format` selects `compact` entries (the serialized key as the field name and value as the field value) or `extended` entries with `key`, `value`, and uppercase header fields. It supports Redis Cluster mode, TLS, replica acknowledgement with `wait.enabled`, heartbeat filtering, bounded batch retries, and memory-aware backpressure using Redis `INFO MEMORY`.

The NATS JetStream sink publishes each serialized event to its mapped destination subject and includes serialized source headers. Configure `debezium.sink.nats-jetstream.url`; optional settings provide JWT/seed, username/password, stream creation, subject lists, memory or file storage, asynchronous publish acknowledgements, and synchronous retry backoff.

The RabbitMQ sink publishes each serialized event to the configured exchange, or to the mapped source destination when `debezium.sink.rabbitmq.exchange` is empty. Set `debezium.sink.type` to `rabbitmq`; `debezium.sink.rabbitmq.routingKey.source` selects `static` (default), `topic`, or `key`. Source headers and delivery mode are sent with each message, null values use `debezium.sink.rabbitmq.null.value`, and source records are acknowledged after publisher confirms. Connection settings use `debezium.sink.rabbitmq.connection.*`; TLS accepts CA, certificate/key, or PKCS#12 file paths.

The RabbitMQ Stream sink publishes to native streams or super streams, maps each event's serialized source headers to application properties, and acknowledges records after broker confirmations. Set `debezium.sink.type` to `rabbitmqstream`; `debezium.sink.rabbitmqstream.stream` selects a fixed destination, while an omitted stream maps from the source destination. Stream retention, super-stream partitions, producer batching, filtering, and PEM, PKCS#12, or JKS TLS stores are configurable under `debezium.sink.rabbitmqstream.*`.

The JDBC Server sink delegates to the JDBC sink connector task for PostgreSQL, MySQL/MariaDB, SQL Server, and Oracle writes. Set `debezium.sink.type` to `jdbc` and provide JDBC connector settings under `debezium.sink.jdbc.*`; each Server batch is committed to the target database before its source records are acknowledged.

The Infinispan sink writes non-null event values to a Hot Rod cache by their serialized keys and acknowledges each batch after `putAll` completes. Set `debezium.sink.type` to `infinispan` and configure `debezium.sink.infinispan.server.host`, `debezium.sink.infinispan.cache`, and optional server port and credentials.

The Azure Event Hubs sink sends serialized values with source headers as application properties and acknowledges records after every batch is accepted. Set `debezium.sink.type` to `eventhubs` and configure `debezium.sink.eventhubs.connectionstring` and `debezium.sink.eventhubs.hubname`; optional settings select a partition, a partition key, dynamic routing, and a maximum batch size.

The SQS sink sends serialized event values to one queue in source order and represents null values with an empty message body. Configure it with `debezium.sink.type: 'sqs'`, `debezium.sink.sqs.region`, and `debezium.sink.sqs.queue.url`. It also accepts `debezium.sink.sqs.endpoint` for local AWS-compatible services, `debezium.sink.sqs.credentials.profile` for a named AWS profile, and `debezium.sink.sqs.fifo.message.group.id` for FIFO queues (default `cdc-group`). The AWS SDK uses its Node.js credential provider chain when a profile is not set.

The SNS sink resolves a destination as a topic ARN, or composes it from `debezium.sink.sns.topic.arn.prefix` and the destination, with `debezium.sink.sns.topic.arn` as the default topic. It publishes batches of up to ten, forwards source headers as string message attributes, and retries failed batch entries. FIFO topics read the message group from the configured header, then the record key, then `default`; an optional deduplication ID header is supported. Configure `debezium.sink.sns.region` and choose a topic mapping setting to enable SNS delivery.

The Google Cloud Pub/Sub sink maps each source destination to a Pub/Sub topic, publishes serialized values with event headers as attributes, and waits for publish confirmations before acknowledging a Server batch. Ordering uses `debezium.sink.pubsub.ordering.key` when configured, otherwise the serialized record key or `debezium.sink.pubsub.null.key`. Configure `debezium.sink.type: 'pubsub'`; optional settings select the project, regional endpoint, emulator address, publisher batching thresholds, flow control, and retry timeouts.

The Apache Pulsar sink maps each source destination to a topic under the configured tenant and namespace, publishes serialized values with record keys and headers, and acknowledges Server batches after message sends and producer flushes complete. Set `debezium.sink.type: 'pulsar'` and `debezium.sink.pulsar.client.serviceUrl`; client and producer options pass through under `debezium.sink.pulsar.client.*` and `debezium.sink.pulsar.producer.*`. The sink also accepts `tenant`, `namespace`, `null.key`, `timeout`, and `producer.batcherBuilder` settings under `debezium.sink.pulsar.*`.

The Qdrant sink maps each source destination to a collection, uses UUID or 64-bit primary keys as point IDs, reads FloatVector or DoubleVector fields as vectors, and maps selected scalar fields to payloads. Envelope create, update, and snapshot events upsert points; deletes and tombstones remove them. Set `debezium.sink.type: 'qdrant'`; `debezium.sink.qdrant.vector.field.names` selects vector fields when a collection has more than one, and `debezium.sink.qdrant.field.include.list.<collection>` selects payload fields. Qdrant uses the Connect schema to map each field type.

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

Expose the Server signal endpoint and health probes with `DebeziumServerApi`:

```ts
import { DebeziumServerApi } from 'debezium';

const api = new DebeziumServerApi(server, { enabled: true, host: '0.0.0.0', port: 8080 });
await api.listen();
```

`POST /api/signals` accepts `{ "id": "snapshot-1", "type": "execute-snapshot", "data": "{...}" }` and returns `202` when queued. The API also serves `/q/health/live`, `/q/health/ready`, and `/q/health`.

```ts
import {
  JsonLinesFileSink,
  PostgresConnector,
} from 'debezium';

const sink = await JsonLinesFileSink.open('./events.ndjson');
const connector = await PostgresConnector.open(
  {
    connection: {
      database: 'app',
    },
    slotName: 'app_slot',
    publicationName: 'app_publication',
    topicPrefix: 'app',
  },
  './offset.json',
  sink,
);

const shutdown = new AbortController();
process.once('SIGINT', () => shutdown.abort());
process.once('SIGTERM', () => shutdown.abort());

try {
  await connector.run({ signal: shutdown.signal });
} finally {
  await connector.close();
}
```

`PostgresConnector.open()` creates a file-backed offset store. When the sink is `JsonLinesFileSink`, the connector checks that checkpoint and output paths do not overlap with each other's lock files. For custom storage or an in-memory run, construct `PostgresConnector` with an `OffsetStore` and `ChangeEventSink`. A custom sink's `writeBatch()` should resolve after its records are durably stored so each following checkpoint represents the same capture progress. The connector closes both resources when `close()` completes. An aborted `run()` signal cancels an active snapshot query or replication stream. Pass a `logger` to `run()` to receive structured progress entries. A sink can expose a stable `checkpointIdentity` to bind its destination to the checkpoint; `JsonLinesFileSink` uses its resolved file path.

## Change records

Each JSON Lines entry contains `topic`, `key`, and `value`. Table topics use `<topicPrefix>.<schema>.<table>`. Row values follow the Debezium envelope with `before`, `after`, `source`, `op`, and processing timestamps. The top-level timestamps describe when the connector handled the record; `source.ts_ms`, `source.ts_us`, and `source.ts_ns` describe the PostgreSQL commit time as Unix epoch values. Snapshot rows and non-transactional logical messages use capture time when PostgreSQL does not provide a commit timestamp. PostgreSQL 14+ logical decoding messages use `<topicPrefix>.message`, include the message prefix and base64 content, and omit `source.schema` and `source.table`. See the [Debezium PostgreSQL event documentation](https://debezium.io/documentation/reference/stable/connectors/postgresql.html) for field semantics.

Initial PostgreSQL snapshots publish one schema-history `CREATE` record per captured table to `<topicPrefix>` before that table's row records. The `no-data` mode publishes these schema records on first startup without copying row data. Records include the table's published columns, primary key columns, native type metadata, defaults, and generated or identity-column flags. Set `includeSchemaChanges: false` or `include.schema.changes=false` to disable these records. Table and column comments are included only when `includeSchemaComments: true` or `include.schema.comments=true` is configured.

When transaction metadata is enabled, the connector emits `BEGIN` and `END` records on `<topicPrefix>.transaction`, plus transaction references on row and logical-message values. Each transaction uses PostgreSQL `BEGIN.final_lsn` in its ID across both boundaries and all change records. Delete records are followed by a null-value tombstone by default. Primary-key updates emit delete and create records with Debezium key-change headers. Row keys use the table's primary key, the selected `REPLICA IDENTITY USING INDEX` index, or a stable unique index for `REPLICA IDENTITY FULL` tables. PostgreSQL `NULLS NOT DISTINCT` indexes can serve as keys when nullable columns are part of a unique key.

The JSON Lines sink syncs each batch before the offset store advances, and checkpoint files use atomic replacement. Delivery is at least once, so consumers can use source LSNs and sequences to recognize replayed records. The connector normalizes common PostgreSQL scalar values: `int8` is an exact JSON integer, `DATE` uses epoch days and Debezium infinity sentinels, `TIME` uses adaptive millisecond or microsecond values, `TIMESTAMP` uses UTC epoch values with Debezium infinity sentinels, and `TIMETZ` and `TIMESTAMPTZ` use UTC ISO 8601 strings at the stored fractional precision. PostgreSQL BC dates and timestamps and wide years are converted with proleptic Gregorian arithmetic. `INTERVAL` uses approximate microseconds with an average month of `365.25 / 12` days, `BIT(1)` is a boolean, longer `BIT` values use little-endian bytes, `HSTORE` defaults to JSON strings with string keys and string-or-null values, and `JSON` and `JSONB` stay as JSON text. Set `hstoreHandlingMode: "map"` for HSTORE values as key-value objects or `"raw"` to retain PostgreSQL's text format. Built-in and user-defined PostgreSQL arrays, including enum and domain arrays, apply the corresponding scalar conversion to each element and follow the element type's PostgreSQL delimiter. Domain columns apply the converter for their base type. Other values use node-postgres type parsers. `stringifyJson()` serializes exact BigInt values as JSON integers, JavaScript `Date` values as ISO 8601 strings, and binary values as base64.

Logical replication slots retain WAL until the connector advances its checkpoint. The connector detects when a saved slot has lost required WAL and gives a recovery message before streaming resumes. Monitor retained WAL and size `pg_wal` capacity for the longest expected gap between connector runs.

## Development

```sh
npm install
npm run typecheck
npm test
npm run build
```

The package outputs ESM and TypeScript declarations under `dist/`.
