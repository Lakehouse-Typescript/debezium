# Changelog

## Unreleased

This release corrects how the connectors read and describe data. Compared with 0.3.0, several schemas, record keys, and defaults change to match Debezium. Read "Changes that can affect consumers" before you upgrade, and try the upgrade on a copy of your setup first.

### Changes that can affect consumers

**PostgreSQL**

- `NOT NULL` columns are now required fields and carry their column default. They were optional before.
- Through Connect properties, `TRUNCATE` is skipped unless `skipped.operations=none`, as in Debezium. The TypeScript `PostgresConnector` still emits truncates by default.
- Transactions no longer have a default size limit. Set `max.transaction.events` to keep one.
- With nanosecond precision, a timestamp outside the supported range is null in a nullable column, and the nearest value in a required one.

**MySQL and MariaDB**

- `TIMESTAMP` is a `ZonedTimestamp` string in UTC. `DATETIME` with up to three fractional digits is in milliseconds.
- `BIT`, `YEAR`, `ENUM`, `SET`, and geometry columns use Debezium's types.
- `NOT NULL` columns are required fields.
- The envelope's `ts_ms` is the time of processing. The time of the change is in `source.ts_ms`.
- Offsets include GTIDs when the server uses them.
- Truncates are skipped by default. Deletes from tables without a key are followed by a tombstone.
- TLS is used when the server offers it, both by the connector and by the JDBC sink. In Connect properties, `database.ssl.mode=required` encrypts without checking the certificate, as in Debezium. Use `verify_ca` or `verify_identity` to check it.

**SQLite**

- Record keys follow the declared primary key, and required columns carry their defaults.
- The connector stops with an error when the database file was replaced with an older copy.

**MongoDB**

- Record keys, numbers, dates, special characters, and the spaces in JSON text are written like Debezium writes them. A key that was `{"$oid":"…"}` is now `{"$oid": "…"}`, and one that was `{"$numberLong":"8"}` can be `8`. Topics hold two keys for a document if they contain records from 0.3.0.
- The sink stores record positions in `__connect_topic`, `__connect_partition`, and `__connect_offset`.

**SQL Server, Oracle, and CockroachDB**

- SQL Server time types carry schema version 1.
- Oracle `DATE` and `TIMESTAMP` are integers in Debezium's time types, and `INTEGER` is a decimal.
- CockroachDB events have `before` set to null unless the changefeed uses `diff`. Heartbeats go to their own topic.

**Connect, sinks, and transforms**

- JSON converters write numbers and text like Java. `replace.null.with.default` defaults to `true`.
- The Kafka sink uses `acks=all` and an idempotent producer.
- A new sink group starts at the beginning of its topics.
- The SQS and SNS sinks skip tombstones.
- The Elasticsearch sink writes dates and times as ISO strings.
- `TimezoneConverter` applies offsets in the correct direction. It subtracted them before.
- `TimestampRouter` defaults to `yyyyMMdd`, `InsertHeader` infers the type of its value, and 64-bit integers in script transforms are numbers.

### Added

- PostgreSQL: schema filters, `message.key.columns`, `skipped.operations`, `time.precision.mode`, snapshot query overrides, heartbeat queries, and connection retries. Options can change while an offset is kept.
- MySQL: table changes read from the binary log, incremental snapshots, reconnects, TLS modes, column filters, snapshot query overrides, heartbeats, and handling modes for decimals, unsigned integers, and binary values.
- SQL Server: `database.names`, `errors.max.retries`, `max.transaction.events`, and a check for changes lost to CDC cleanup. Oracle: `max.transaction.events`. MongoDB: `errors.max.retries`.
- A warning, `DEBEZIUM_UNUSED_OPTIONS`, that names configured options without an effect.
- File locks show that their owner is alive, so another host can take over a lock that has been silent for 60 seconds.

### Fixed

- MySQL transactions larger than memory buffers, long-running snapshots, and rows written before a table change no longer lose or misread data.
- PostgreSQL unchanged TOAST values, domains, enums, special numbers, infinite dates, and out-of-range timestamps are kept or marked like Debezium does it.
- The MySQL connector and the JDBC sink can log in to accounts that use `caching_sha2_password`, the default since MySQL 8.0.
- PostgreSQL waits for a replication slot that a stopped connection still holds.
- PostgreSQL can restart when its offsets are stored in Kafka, Redis, or a Java offset file. It rejected its own saved position before. Oracle continues inside a transaction with these stores.
- The embedded Engine and the Server use `offset.storage` and `offset.storage.file.filename`. They ignored them and kept offsets in memory, so every start took a new snapshot.
- PostgreSQL starts again after it was killed before its first position was saved. It takes a new snapshot and keeps the slot, and also accepts a slot that was created in advance. It refused to start before.
- A signal that cannot be carried out no longer stops a connector. It is ignored with a `DEBEZIUM_SIGNAL_IGNORED` warning, and a snapshot that fails before its first row is skipped with a `DEBEZIUM_SNAPSHOT_SKIPPED` warning.
- PostgreSQL and Oracle read the next table from its first row after an incremental snapshot of another table was stopped. They skipped rows before.
- PostgreSQL incremental snapshots read a chunk again when their connection is lost. Its rows could be missing before. Read-only snapshots no longer hold back changes and signals until a table is finished.
- Incremental snapshots continue at the same row after any number of restarts. A stop signal applies to the tables requested before it, and they stay stopped after a restart.
- MySQL stops with an error at a snapshot row that cannot be converted. It waited forever before.
- SQL Server incremental snapshots continue after a column was dropped, streaming no longer keeps the isolation level of the snapshot, and `when_needed_no_data` continues without a snapshot when the saved position is gone.
- Oracle reconnects after more kinds of lost connections, and warns with `DEBEZIUM_ORACLE_RAC` on clusters, which are not supported.
- CockroachDB rereads its tables completely after an expired cursor, and a relative cursor such as `-1h30m` keeps its time across reconnects. Other relative forms, such as `-1 day`, are rejected.
- The MongoDB sink keeps the digits and types of numbers in plain JSON, and fields named `__proto__`.

### Performance

- Snapshots and streaming are faster for PostgreSQL and MySQL. In a local test with 100,000 rows, PostgreSQL snapshots went from about 43,000 to 70,000 rows per second, and streaming from about 23,000 to 46,000.
- JSON conversion with schemas is about three times faster, because the text of each schema is written once.

### Packaging

- Dependency ranges now have an upper limit, so a new major version of a client cannot break an installation.
- Continuous integration runs the PostgreSQL and MySQL tests against real servers.

## 0.3.0

- Added isolated SQLite capture logs, capture identifiers, single-owner locks, explicit adoption of legacy logs, and safe offset-based log compaction.
- Added SQLite checks for schema changes during restart and integer precision, with focused tests for concurrent captures and checkpoint failures.
- Made connector clients load when their connector is used, so installations can use SQLite or the Engine without installing every database and sink client.
- Added a clean-install package check for runtime imports and strict TypeScript declarations when optional clients are absent.

## 0.2.0

- Added the JDBC sink connector with PostgreSQL, MySQL/MariaDB, SQL Server, and Oracle providers, key modes, field filters, transactional sink batches, and insert, upsert, update, delete, and truncate handling.

- Added the Java-compatible Debezium tracing Kafka producer interceptor with header context propagation, producer spans, and an extensible TypeScript interceptor registry.
- Added the Debezium scripting WebAssembly engines `wasm.chicory` and `wasm.chicory-interpreter` with file-URI loading and the Connect record host bindings.
- Added Oracle OpenLogReplicator streaming with framed protocol handling, transaction event conversion, and committed SCN/index recovery.
- Added Kafka Connect Oracle `database.url` support for Oracle JDBC URLs, TNS aliases, Easy Connect strings, and connect descriptors, with Java-compatible default listener port `1528`.
- Added Oracle `query.fetch.size` with Java's 10,000-row default and a separate snapshot page-size setting.
- Added Java-compatible Oracle `database.query.timeout.ms`, with query cancellation and the 600,000-millisecond default.
- Added SQL Server `data.query.mode` and paged `streaming.fetch.size` settings, merging per-table pages in transaction order.
- Added PostgreSQL replication status updates with the Java-compatible `status.update.interval.ms` setting.
- Added PostgreSQL connector, manual, and combined driver LSN flush modes with timeout actions and the legacy `flush.lsn.source` alias.
- Added PostgreSQL `publish.via.partition.root` support for newly created publications.
- Added MongoDB TLS client keystore and server truststore support for JKS and PKCS12 files.
- Added a MongoDB authentication provider registry for Java-compatible `mongodb.authentication.class` names.
- Added MongoDB `cursor.pipeline` stages with Java-compatible `internal_first`, `user_first`, and `user_only` ordering.
- Added MongoDB oversized-event `fail`, threshold-based `skip`, and fragment-reassembling `split` modes.
- Added MongoDB `skipped.operations` filtering with the Java-compatible default to skip truncate operations.
- Added MongoDB regex and literal database/collection filter modes with Java-compatible anchored, case-insensitive regex matching.
- Added per-collection MongoDB initial snapshot filter overrides.
- Added PostgreSQL recovery snapshots that catch up from the saved WAL position while holding the snapshot transaction.
- Aligned CockroachDB snapshot selection with the shared snapshotter registry, including configuration-based and custom snapshot modes.
- Added Kafka Connect `MemoryOffsetBackingStore` class-name support for in-memory worker offsets.
- Added Java-compatible Kafka Connect `FileOffsetBackingStore` support with connector-scoped JSON offsets.
- Added the CockroachDB source connector with sinkless SQL streaming, reusable Kafka-backed changefeeds, stale-cursor recovery, grouped feeds, sink tuning, PEM transport security, CockroachDB schema discovery, typed Connect records, exact decimal values, and resolved timestamp offsets.
- Added Confluent-compatible Connect JSON Schema conversion with Registry reference resolution, Connect schema metadata, optional fields and defaults, maps, unions, decimal formats, and exact 64-bit integers.
- Added the Confluent-compatible Connect Protobuf converter with Schema Registry references, message-index framing, nested Connect values, nullable fields, and exact signed 64-bit integers.
- Added Confluent-compatible Schema Registry Avro conversion with asynchronous registry I/O, Connect schema/default preservation, and Apicurio compatibility API support.
- Added Kafka Connect worker-level Kafka and Redis source offset storage with explicit factory overrides and Connect-compatible Kafka topic defaults.
- Added the Debezium Server Qdrant sink with schema-aware vector and payload mapping, UUID and 64-bit point IDs, field selection, and upsert/delete acknowledgements.
- Added the Debezium Server Apache Pulsar sink with tenant and namespace topic mapping, string and byte event formats, message keys and headers, producer batching, delivery acknowledgements, and Java-compatible configuration.
- Added the Debezium Server Google Cloud Pub/Sub sink with topic mapping, ordering keys, header attributes, publisher batching, flow control, retries, and delivery acknowledgements.
- Added Kafka Connect REST config discovery and validation, connector and topic metadata, worker information, and host-backed logger administration routes.
- Added Kafka Connect file, directory, and environment configuration providers with worker-configured aliases, runtime substitution, and TTL-based connector refresh through `config.action.reload`.
- Added source and sink Kafka Connect error tolerance, retriable backoff, structured error reports, and host-provided dead-letter delivery for transformation failures.
- Added configurable Engine transformation and conversion concurrency, with ordered batch delivery and unordered single-record callbacks.
- Added the Java-compatible binlog `TinyIntOneToBooleanConverter` for MySQL and MariaDB custom converter configs.
- Added the Java-compatible binlog `ZeroDateFallbackConverter` with type, selector, and column-level fallback settings.
- Added Oracle `NumberOneToBooleanConverter` and `RawToStringConverter` to the built-in custom converter registry.
- Added Java-compatible Avro and Unicode schema and field name adjustment across source workers.
- Added Debezium default, schema, regex-routing, and Unicode topic naming strategies, including routed-key uniqueness fields across source connectors.
- Added the Elasticsearch sink connector for Debezium envelopes, flattened events, and plain records, with shared Connect and Server bulk delivery.
- Added SQLite as a source connector with transactionally logged triggers, WAL snapshots, schema events, and resumable change IDs.
- Added Java-compatible MySQL and MariaDB schema history files and Kafka topics, all-table history defaults, and saved-offset schema recovery.
- Added Redis Streams schema history with the Java-compatible key and record field, TLS key stores, Redis Cluster, retries, and optional replica acknowledgement.
- Added S3-backed schema history for MySQL, MariaDB, Oracle, and SQL Server, with AWS credential-chain support and S3-compatible endpoints.
- Added Azure Blob schema history for MySQL, MariaDB, Oracle, and SQL Server, with connection-string and Azure credential-chain authentication.
- Added S3 oversized-record claim checks to `EnforceRecordSize` through the Java-compatible storage class name and asynchronous transform pipeline.
- Added Redis-backed source offset storage with Connect JSON records, Redis Cluster, TLS, retries, and optional replica acknowledgement.
- Added a shared relational custom-converter SPI and Java-compatible column mappings for MySQL, MariaDB, PostgreSQL, Oracle, and SQL Server.
- Added the Debezium FieldToEmbedding SMT with FloatVector output, Java-compatible OpenAI settings, async model calls, and a pluggable model factory.
- Added Java-compatible binlog.metadata.based.schema mode and message.key.columns mappings for MySQL and MariaDB.
- Added the Debezium scripting `Filter` transformation with Java-compatible `condition`, topic selection, and null-handling configuration.
- Added Java-compatible Engine offset commit policies with periodic, always, and custom modes, idle-poll evaluation, and shutdown flushing.
- Added record-level Engine shutdown strategies before and after consumer delivery, available through the Engine and Server builders.
- Added PostgreSQL `read.only` incremental snapshots with transaction-snapshot watermarks and heartbeat-driven chunk progress.
- Added signal-driven MySQL and MariaDB incremental snapshots with primary or surrogate key chunk scans, watermark-based change reconciliation, pause/resume/stop controls, and resumable chunk offsets.
- Added signal-driven MongoDB incremental snapshots with chunked key scans, watermark-based change reconciliation, pause/resume/stop controls, and resumable chunk state.
- Added Java-compatible PostgreSQL `offset.mismatch.strategy` values for checkpoint and replication slot reconciliation.
- Aligned the PostgreSQL output plugin default with Debezium's `decoderbufs` default.
- Aligned PostgreSQL publication, snapshot isolation, and snapshot fetch defaults with Debezium.
- Added PostgreSQL `slot.stream.params` support for decoder-specific replication options.
- Added PostgreSQL slot startup retry controls with Debezium-compatible defaults.
- Added PostgreSQL `replica.identity.autoset.values` for per-table replica identity configuration.
- Added PostgreSQL 9.4-compatible replication slot inspection using JSON metadata and the legacy `restart_lsn` fallback.
- Aligned PostgreSQL native point, circle, line, and geometry-array Connect schemas and values with Debezium's logical geometry types.
- Added the PostgreSQL `slot.drop.on.stop` option for orderly slot cleanup, with the Java-compatible default of `false`.
- Added PostgreSQL `decoderbufs` plugin support with direct table metadata discovery, type-aware tuple conversion, and transaction-boundary WAL checkpoints.
- Added PostgreSQL logical decoder selection to the TypeScript connector, CLI configuration, and Kafka Connect-compatible settings.
- Added the Debezium Server JDBC sink by delegating to the JDBC sink connector task and acknowledging source records after transactional batch flushes.
- Added the Debezium Server Infinispan sink with Hot Rod connection settings, batched cache writes, and source acknowledgement after cache updates.
- Added the Debezium Server Azure Event Hubs sink with partition routing, bounded event batches, header properties, and batch-accepted source acknowledgements.
- Added the Debezium Server HTTP sink with Java-compatible configuration, retrying delivery, batching, custom headers, and JWT, OAuth2, and Standard Webhooks authentication.
- Added Debezium Server sink selection by `debezium.sink.type`, with built-in Kafka, HTTP, Kinesis, SQS, and SNS factories and a sink registry for extensions.
- Added the Debezium Server Kinesis sink with Java-compatible settings, 500-record batching, partial failure retries, and AWS profile credentials.
- Added the Debezium Server SQS sink with Java-compatible queue, endpoint, AWS profile, FIFO message group, and five-attempt delivery behavior.
- Added the Debezium Server SNS sink with destination ARN mapping, 10-message batches, header attributes, FIFO grouping/deduplication, and partial failure retries.
- Added the Debezium Server Redis Streams sink with compact and extended message fields, Redis Cluster and TLS connections, heartbeat filtering, replica acknowledgement, retries, and memory-aware backpressure.
- Added the Debezium Server NATS JetStream sink with subject routing, message headers, JWT and user credentials, optional stream creation, async acknowledgements, and synchronous retry backoff.
- Added the Debezium Server RabbitMQ AMQP sink with static, topic, and key routing, optional queue creation, TLS connections, recovery, and publisher-confirm acknowledgements.
- Added the Debezium Server RabbitMQ Stream sink with stream and super-stream delivery, retention, producer filtering, TLS stores, and broker-confirmed acknowledgements.
- Added MongoDB deployment, database, and collection capture scopes plus Java-compatible before-image, after-image, and Extended JSON modes.
- Added Debezium Server signal and health endpoints with Engine lifecycle readiness reporting.
- Added independent Engine key, value, and header serialization formats with converter registry support and Debezium Server property mapping.
- Added the MongoDB sink connector with schema-aware BSON conversion, key modes, collection routing, field filters, deletes, truncates, and bulk writes.
- Added Oracle snapshot and LogMiner table schema-history records with `DBMS_METADATA` DDL, refreshed column metadata, and schema-only `no_data` and `recovery` startup.
- Added Oracle schema-change records for table renames, including captured and filtered destination names.
- Added per-task in-process signal readers and sequential worker dispatch to optional source-task signal handlers.
- Added shared decoding for Debezium logging, schema-change, and snapshot signal actions.
- Added Oracle decimal and interval handling modes with precise, string, and double numeric representations, microsecond or ISO interval values, and the Debezium JSON logical schema.
- Aligned Oracle schema-history type codes for binary floats, RAW, DATE, BFILE, and zoned timestamps with JDBC metadata.
- Added PostgreSQL snapshot and schema-only startup schema-change history records with table and column metadata and Java-compatible Connect schemas.
- Extended PostgreSQL 10+ `pgoutput` compatibility across version-specific catalog metadata, with logical message capture negotiated on PostgreSQL 14+.
- Added SQL Server snapshot and schema-only startup schema-change history records with table and column metadata.
- Added MySQL and MariaDB schema-change history records for snapshot tables and recognized table and database DDL, with Java-compatible Connect schemas and metadata.
- Improved MySQL and MariaDB table rename parsing while preserving column and index rename behavior.
- Added MySQL and MariaDB `when_needed` snapshot mode with saved GTID and binlog-position availability checks.
- Added MongoDB `no_data` and `when_needed` snapshot modes with expired-resume-position recovery.
- Added SQL Server `recovery` and `when_needed` snapshot modes with CDC retention checks.
- Added Oracle `recovery` and `when_needed` snapshot modes with redo retention checks.
- Added SQL Server `when_needed_no_data` mode with a retention-aware current-position restart.
- Added MySQL and MariaDB `recovery` snapshot mode for saved-offset or current-position startup without a data snapshot.
- Added MySQL and MariaDB `gtid.ignore.on.recovery` to resume using the saved binlog file and position.
- Added the embedded Engine signaler and a shared in-process signal queue on source task contexts.
- Added `ActivateTracingSpan` with OpenTelemetry API context extraction, envelope-timed spans, source attributes, and propagated headers.
- Added OpenLineage topic/schema discovery with RUNNING events, HTTP and console emitters, connector context, job facets, and a pluggable emitter factory.
- Added opt-in MySQL and MariaDB transaction metadata records and per-event transaction blocks.
- Added MongoDB `MongoToRelationalMapper` with inferred Connect document schemas, collection mappings, and JSON output modes.
- Added the PostgreSQL `TimescaleDb` transform with async catalog lookup, chunk and aggregate routing, and source metadata headers.
- Applied Connect source transformations before writing records and committed offsets for records filtered by the chain.
- Added structured CloudEvents JSON conversion with generated source-specific IDs, Debezium metadata extensions, header metadata, JSON data, and a registry-delegated Avro data path.
- Added Debezium `GeometryFormatTransformer` with WKB and EWKB conversion for geometry values.
- Added the MongoDB outbox event router with Extended JSON document conversion and configurable payload expansion.
- Added Debezium `ContentBasedRouter` with a built-in JavaScript engine and a registry for additional scripting languages.
- Added the Neo4j CUD converter for mapping Debezium envelopes to node and relationship events.
- Added the Neo4j Debezium converter for mapping Neo4j EXTENDED CDC events to relational envelopes.
- Added Kafka Connect connector-only restart lifecycle operations while keeping active source and sink tasks running.
- Added Debezium `ExtractSchemaToNewRecord` with source column metadata and Java-compatible schema-name adjustment modes.
- Added Debezium Geometry and Geography Connect schemas and the `SwapGeometryCoordinates` transformation.
- Serialized PostgreSQL replication callbacks in arrival order so relation metadata, transaction assembly, durable checkpoints, and acknowledgements follow WAL order.
- Added a Debezium Server builder with registered source connector lookup, in-memory offset defaults, sink configuration, and lifecycle callbacks.
- Added a registry-backed embedded engine builder with in-memory offset defaults, single-record notifications, and connector lifecycle callbacks.
- Added a Kafka Connect converter registry for JSON, string, byte-array, and simple-header converters, wired to KafkaJS source and sink class-name settings.
- Added Debezium `ByteArrayConverter` and `BinaryDataConverter` with optional delegate converter configuration.
- Added Java-shaped PostgreSQL Connect schemas and `Struct` values for table records, snapshots, transactions, heartbeats, and logical decoding messages.
- Registered the PostgreSQL source connector with Debezium-style configuration and Kafka Connect checkpoint offsets.
- Added `VectorToJsonConverter` for Debezium float, double, and sparse vector logical schemas.
- Added Kafka Connect `ReplaceField` key and value transformations for include/exclude filters and field renaming.
- Added Kafka Connect `SetSchemaMetadata` key and value transformations for Connect schema names and versions.
- Added Kafka Connect `Cast` key and value transformations for primitive values and selected struct fields.
- Added Kafka Connect `Flatten` key and value transformations for nested struct and map records.
- Added Kafka Connect `MaskField` key and value transformations with schema-aware replacement values.
- Added the Kafka Connect `InsertHeader` transformation for adding literal string headers.
- Added Kafka Connect `HeaderFrom` key and value transformations with copy and move operations.
- Added Kafka Connect `DropHeaders` transformation for removing named record headers.
- Added Kafka Connect `Filter` with conditional transform execution, predicate references, and negation.
- Added Kafka Connect `TimestampConverter` key/value and `TimestampRouter` transformations with Java-style date patterns.
- Added Debezium `FieldValueMatches` predicate for full or partial regular-expression matching on nested value fields.
- Added JDBC `CollectionNameTransformation` and `FieldNameTransformation` with prefix/suffix and naming-style support.
- Added PostgreSQL `DecodeLogicalDecodingMessageContent` to turn JSON logical messages into outbox-ready Debezium envelopes.
- Added the Kafka Connect `HasHeaderKey`, `RecordIsTombstone`, and `TopicNameMatches` predicates.
- Added Debezium PartitionRouting with nested key/envelope field selection, delete-aware change paths, and Java or Murmur hashing.
- Added MongoDB ExtractNewDocumentState with BSON schema conversion, partial update merging, shared delete handling, metadata projection, and optional struct flattening.
- Added the MySQL `ReadToInsertEvent` transform to convert snapshot read operations into create operations.
- Applied the JDBC sink `batch.size` setting and drain pending records before database pre-commit.
- Added the Debezium outbox `EventRouter` transform with topic routing, payload extraction, event ID headers, and additional field placement.
- Added Debezium `StringifyFields` support for top-level and nested value fields with schema updates.
- Added the Debezium logical topic router with topic-derived key uniqueness, envelope schema updates, and the legacy table-router alias.
- Added the Debezium schema-change event filter for table and database change types.
- Added the Debezium HeaderToValue transformation with nested field mapping and move/copy operations.
- Applied configured Kafka Connect transformations in source and sink workers through a built-in, extensible transformation registry.
- Added a built-in connector registry with Debezium class names and flat configuration adapters for PostgreSQL, MySQL, MariaDB, MongoDB, Oracle, SQL Server, and the JDBC sink.
- Added the Debezium `TimezoneConverter` SMT with logical timestamp and source epoch conversion plus topic/table field selection.
- Added `EnforceRecordSize` with proportional string/byte truncation and an extensible claim-check storage provider contract.
- Added an Oracle source connector with SCN-consistent snapshots, committed LogMiner change streaming, and optional transaction metadata.
- Add SQL Server LSN and transaction-log position primitives for CDC offset handling.
- Add a SQL Server source connector with initial snapshots, CDC streaming, transaction metadata, and LSN-based offsets.
- Added typed connector configuration definitions with parsing, field validation, and secret redaction.
- Added a multi-connector Connect worker with connector/task status and pause, stop, and resume lifecycle operations.
- Added Connect REST endpoints for connector configuration, status, tasks, plugin validation, and source offset management.
- Added a KafkaJS source offset store using the connector-scoped JSON key format and compacted topic snapshots.
- Added Kafka Connect connector config, task config, target state, and task commit persistence in a compacted config topic.
- Added Kafka consumer-group membership and virtual-partition ownership for Connect workers.
- Distributed connector lifecycle and independently assigned source/sink task IDs across Connect workers using committed task configs.
- Added a compacted Kafka status backing store for connector, task, and active-topic state.
- Added active topic tracking with connector topic query and reset operations.
- Applied connector task reconfiguration requests by regenerating task configs and restarting managed tasks while preserving connector offsets.
- Started connectors in their requested paused state with task gates held before records can flow.
- Added consistent initial snapshots and resumable binlog streaming for MySQL and MariaDB source tasks.
- Added a MongoDB source connector with collection snapshots, change-stream envelopes, and BSON resume-token offsets.
- Added shared Debezium envelope schemas and event builders for all six operation codes.
- Added transaction block, metadata key/value, and per-collection event-count schemas and builders.
- Preserved millisecond, microsecond, and nanosecond event timestamps in shared envelopes.
- Added Kafka Connect-compatible JSON and header converter APIs with schema-aware serialization.
- Added Kafka Connect string and byte-array converters and type-inferred simple header conversion.
- Added Kafka Connect `ExtractField` and `ValueToKey` transforms, including V2 nested field paths.
- Added Kafka Connect `RegexRouter` with topic matching and capture-group replacements.
- Added Kafka Connect `HoistField` and metadata-driven `InsertField` key/value transforms.
- Added a composable SMT chain and Debezium's ExtractNewRecordState behavior for delete handling and metadata projection.
- Added ExtractChangedRecordState headers for changed and unchanged fields.
- Added an embedded engine API with batch consumers, per-record offset acknowledgements, and configurable record formatting.
- Added Connect sink record and connector/task contracts with partition lifecycle and offset hooks.
- Added a transport-neutral Connect sink worker with partition assignment, safe commits, SMTs, and retriable task errors.
- Added a KafkaJS consumer adapter for Connect sink tasks, with schema-aware conversion and task-approved offset commits.
- Added Kafka producer start/close lifecycle management to source workers and a KafkaJS source-record writer.
- Added a typed connector plugin registry with names, aliases, and source/sink discovery.
- Added a PostgreSQL source task adapter that waits for engine acknowledgements before persisting and acknowledging WAL progress.
- Added a standalone server lifecycle that starts a source engine, delivers sink batches, and closes both components together.
- Added a KafkaJS server sink with Connect JSON conversion and broker-acknowledged batch writes.

- Fixed offset handling so PostgreSQL transaction checkpoints advance after complete batches are safely delivered.
- Made source-worker and Engine shutdown wait for in-flight work and close resources reliably.
- Corrected PostgreSQL replication-option quoting, publication metadata parsing, and imported-snapshot isolation.
- Added tests for PostgreSQL replay and publication preservation, SQLite snapshot and change capture, and lifecycle shutdown.
- Reworked the README and guides with a quick start and task-based documentation.

## 0.1.0

- Added Connect-compatible schemas, structs, source records, connector/task contracts, and a reusable source worker.
- Added memory and atomic file-backed source offset stores for resumable connector tasks.
- Included Node.js and PostgreSQL declaration dependencies for TypeScript consumers.
- Matched snapshot row columns to PostgreSQL publication rules, including stored generated columns.
- Refreshed the when-needed snapshot when a slot becomes unavailable before streaming starts.
- Converted zero-length text-like and enum range bounds to quoted empty values.
- Accepted quoted PostgreSQL publication identifiers up to 63 UTF-8 bytes.
- Emitted PostgreSQL transaction IDs as unsigned 32-bit values.
- Emitted PostgreSQL TSQUERY prefix and weight modifiers in canonical order.
- Validated CLI and reconnect configuration field names before opening the output file.
- Matched table, column, and logical-message patterns against complete values.
- Retried transient PostgreSQL availability failures during startup, stream setup, and streaming, and resumed incomplete initial snapshots.
- Retried node-postgres connection establishment timeouts with the configured backoff.
- Cancelled active PostgreSQL snapshot reads when the connector receives an abort signal.
- Added Debezium-compatible HSTORE conversion with JSON, map, and raw output modes.
- Added optional Debezium-style heartbeat records for observed committed WAL progress.
- Added consistent table include and exclude filtering for PostgreSQL snapshots and streams.
- Added column include and exclude filtering for snapshot and streamed row values while preserving event keys.
- Added opt-in PostgreSQL publication creation and filtered table-membership synchronization.
- Preserved case-sensitive PostgreSQL publication names during logical replication startup.
- Used PostgreSQL `BEGIN.final_lsn` to keep transaction IDs stable across boundary and change records.
- Synchronized filtered publications when their table filters select no tables.
- Preserved PostgreSQL row filters and explicit column lists on retained tables during filtered publication synchronization.
- Emitted pgoutput commit timestamps as Unix epoch values in source metadata.
- Retried PostgreSQL serialization failures and deadlocks during snapshots using the reconnect policy.
- Added anchored include and exclude filters for logical decoding message prefixes.
- Added an initial-only snapshot mode that resumes streaming on the next run.
- Added an always snapshot mode that refreshes table state on each start before streaming.
- Added a when-needed snapshot mode that refreshes table state when its saved WAL position is unavailable.
- Added snapshot-only table selection through `snapshotIncludeCollectionList`.
- Added optional skipping of updates with unchanged selected columns for `REPLICA IDENTITY FULL` tables.
- Added configurable `BYTEA` handling as bytes, Base64, URL-safe Base64, or hexadecimal strings.
- Added opt-in binary value transfer for PostgreSQL `pgoutput` streams.
- Decoded catalog-resolved PostgreSQL ranges and multiranges during binary transfer, including arrays and domains.
- Refreshed binary type mappings when PostgreSQL relation schemas change.
- Parsed streamed text values once using current PostgreSQL relation mappings.
- Added PostgreSQL `pgoutput` origin filtering to prevent loops in cascaded replication.
- Checked PostgreSQL version requirements before slot or snapshot work for version-gated `pgoutput` options.
- Checked the documented PostgreSQL 15 minimum before publication, slot, or snapshot work.
- Validated UTF8 server encoding before PostgreSQL capture starts.
- Set UTF8 client encoding, ISO date output, and precise floating-point output on each PostgreSQL session.
- Validated logical WAL availability before publication, slot, or snapshot work, including PostgreSQL 19 automatic activation.
- Added PostgreSQL 17 failover-enabled logical replication slots with cluster-aware checkpoint identity.
- Documented PostgreSQL 17 failover slot synchronization and promotion-readiness prerequisites.
- Added configurable PostgreSQL snapshot isolation levels with a `serializable` default.
- Added a configurable delay before each new snapshot starts.
- Added exact ISO duration output for PostgreSQL intervals with `intervalHandlingMode: "string"`.
- Added precise, string, and double representations for PostgreSQL numeric values.
- Added locale-aware PostgreSQL MONEY conversion with configurable precise scale.
- Added canonical PostgreSQL `pg_lsn` conversion for scalar values, arrays, and domains.
- Decoded binary PostgreSQL arrays with catalog-resolved element converters.
- Decoded binary PostgreSQL enum values to their labels across scalars, arrays, and domains.
- Decoded binary PostgreSQL XML and CITEXT values to strings across scalars, arrays, and domains.
- Converted native PostgreSQL geometric values into structured point, line, circle, and WKB geometry objects.
- Converted PostGIS `geometry` and `geography` values to EWKB and SRID objects across snapshots, streams, arrays, and domains.
- Decoded binary PostgreSQL `TSVECTOR` values to normalized lexeme strings across scalars, arrays, and domains.
- Decoded binary PostgreSQL `TSQUERY` values to canonical query strings across snapshots, streams, arrays, and domains.
- Decoded binary PostgreSQL `jsonpath` values to SQL/JSON path strings across scalars, arrays, and domains.
- Decoded binary PostgreSQL `pg_node_tree` values to their internal node-tree text representation.
- Decoded binary PostgreSQL `pg_snapshot` values to canonical strings across scalars, arrays, and domains.
- Decoded legacy PostgreSQL `txid_snapshot` values to canonical strings across scalars, arrays, and domains.
- Converted PostgreSQL `xid`, `cid`, `xid8`, and `tid` values across snapshots, streams, arrays, and domains.
- Decoded PostgreSQL `int2vector` and `oidvector` values as numeric arrays across snapshots, streams, and domains.
- Decoded PostgreSQL `refcursor` values as portal-name strings across snapshots, streams, arrays, and domains.
- Decoded binary PostgreSQL `ltree` values to label path strings across scalars, arrays, and domains.
- Decoded pgvector `vector`, `halfvec`, and `sparsevec` values across binary and text formats, arrays, and domains.
- Converted binary PostgreSQL network and MAC address values to PostgreSQL-compatible strings across scalars, arrays, and domains.
- Converted binary values for PostgreSQL's built-in range and multirange types to strings across scalars, arrays, and domains.
- Decoded binary HSTORE values with the configured JSON, map, or raw representation across scalars, arrays, and domains.
- Rejected checkpoint and output paths that overlap through file lock artifacts.
- Selected PostgreSQL event keys according to each table's replica identity mode.
- Supported `NULLS NOT DISTINCT` unique indexes as stable keys for `REPLICA IDENTITY FULL` tables.
- Added lost-WAL detection and recovery guidance when resuming a saved replication slot.
- Parsed PostgreSQL arrays using each element type's delimiter, including comma-containing box values.
- Snapshot ordinary publication tables independently while retaining full partition-root scans.
- Added an optional shared-lock mode for consistent PostgreSQL snapshots.
- Preserved configured PostgreSQL TOAST placeholders through text conversion and failed fast for permanent TLS connection errors.
- Added nested database and filesystem error details to the command line output.
- Reset reconnect backoff after a stream has run for one minute.
- Reserved JSON Lines output files to one connector process with stale-lock recovery.
- Added snapshot, durable LSN, streaming, and reconnect progress logging to the CLI and TypeScript API.
- Validated replication slot names against PostgreSQL's accepted character set.
- Validated numeric configuration against safe count and runtime timer limits.
- Added a 10-second default timeout for PostgreSQL connection attempts.
- Validated separate checkpoint and output paths in the CLI.
- Retried transient replication failures while surfacing permanent PostgreSQL errors immediately.
- Added a PostgreSQL capture engine with initial snapshots, pgoutput streaming, and durable checkpoints.
- Bound file sink destinations to checkpoint identity and made publication keys require all published index columns.
- Validated replication slot type, database, and output plugin before recovery.
- Aligned snapshot rows with publication filters and streaming scalar mappings.
- Added PostgreSQL interval conversion with the Debezium average-month rule across supported interval display styles.
- Added Debezium-compatible infinity values and wide-range Gregorian conversion for PostgreSQL dates and timestamps.
- Added PostgreSQL bit values, scalar array mappings, and commit-consistent transaction references.
- Added catalog-driven conversion for user-defined enum and domain arrays and domain scalar values.
- Added a configurable placeholder for unchanged PostgreSQL TOAST values.
- Matched Debezium logical-message source fields by omitting schema and table values.
- Supported empty publications for logical-message-only capture.
- Aligned snapshot and streaming keys with configured replica-identity indexes.
- Added Debezium-style JSON records, common PostgreSQL scalar mappings, and bounded transaction buffers.
- Set a stable PostgreSQL date output style for snapshot and replication sessions.
- Added a JSON Lines sink, a TypeScript API, and the `debezium-ts` command line runner.
