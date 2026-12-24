# PostgreSQL source connector

This guide prepares PostgreSQL, starts a capture with the command-line runner, and explains the saved records and checkpoints.

## PostgreSQL setup

Enable logical replication in PostgreSQL and restart the server after changing these settings. The connector also sets a consistent date format and precise floating-point output for its database session.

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

## Run the command-line runner

Install the package and create a JSON configuration file:

```sh
npm install debezium
```

```json
{
  "connection": {
    "database": "app"
  },
  "pluginName": "pgoutput",
  "slotName": "app_slot",
  "publicationName": "app_publication",
  "topicPrefix": "app",
  "snapshotMode": "initial",
  "provideTransactionMetadata": true
}
```

The connection accepts `PGHOST`, `PGPORT`, `PGUSER`, and `PGPASSWORD` environment variables. Keep the database name in the JSON file. Connections time out after 10 seconds by default. Set `connectionTimeoutMillis` to `0` to wait without a timeout.

## Connection and replication settings

The runner validates the JSON configuration before opening the output file.

`slotName` uses lowercase letters, digits, and underscores, as required by PostgreSQL replication slots.

`pluginName` selects `pgoutput` or `decoderbufs`. The default is `decoderbufs`, which must be installed on the PostgreSQL server. The quick-start config selects `pgoutput`, which is included with PostgreSQL.

Set `slotStreamParams` or Kafka Connect's `slot.stream.params` to pass semicolon-separated `key=value` options to the logical decoding plugin. Malformed entries are logged and skipped.

`slotMaxRetries` and `slotRetryDelayMs` control retries when starting the replication stream. They default to `6` retries and a 10,000 ms delay, matching Debezium's PostgreSQL settings. The separate `reconnect` settings control backoff after streaming has started.

`statusUpdateIntervalMs` or Kafka Connect's `status.update.interval.ms` controls replication status updates during streaming. It defaults to 10,000 ms.

`lsnFlushMode` or Kafka Connect's `lsn.flush.mode` selects how PostgreSQL replication progress is confirmed. It defaults to `connector`, which confirms persisted offsets; `manual` leaves slot confirmation to external operations; `connector_and_driver` also enables driver keepalive updates capped at the durable checkpoint. The deprecated `flushLsnSource` or `flush.lsn.source` setting maps `true` to `connector` and `false` to `manual`. Set `lsnFlushTimeoutMs` and `lsnFlushTimeoutAction` (Connect: `lsn.flush.timeout.ms` and `lsn.flush.timeout.action`) to choose the flush wait limit and whether a timeout fails, warns, or continues.

Committed transactions are grouped for delivery and checkpointing. `streamingBatchSize` defaults to 128 transactions. Set it to 1 for per-transaction delivery. `streamingBatchIntervalMs` defaults to 25 and `streamingBatchMaxBytes` defaults to 16 MiB. Connect accepts the corresponding `postgres.streaming.batch.size`, `postgres.streaming.batch.interval.ms`, and `postgres.streaming.batch.max.bytes` settings. Each record retains its transaction offset. Recovery resumes from the last durable checkpoint and can redeliver the current group. Incremental snapshots and their signals use per-transaction delivery.

## Publications and table access

`publicationName` accepts PostgreSQL quoted identifiers, including spaces and punctuation, up to 63 UTF-8 bytes. The connector quotes it when creating or synchronizing publications for `pgoutput`.

`publicationAutoCreateMode` defaults to `all-tables`, which creates a missing publication for every table when using `pgoutput`. Set it to `disabled` to use an existing publication, `filtered` to create a missing publication from `tableIncludeList` or `tableExcludeList` and synchronize existing table publications to those filters while preserving row filters and explicit column lists on retained tables, or `no-tables` to create a missing empty publication for logical-message capture. Existing publications in `all-tables` and `no-tables` modes are used as configured. Grant `CREATE` on the database for publication creation; filtered mode also needs ownership of matching tables to create or synchronize membership, and `all-tables` requires superuser privileges.

Set `publishViaPartitionRoot` or Kafka Connect's `publish.via.partition.root=true` to have PostgreSQL report partitioned table changes through their partition root when the connector creates a publication. The default is `false`.

Set `replicaIdentityAutosetValues` or Kafka Connect's `replica.identity.autoset.values` to apply per-table replica identity settings to captured tables at startup. Use comma-separated entries such as `public.orders:FULL,public.audit:INDEX audit_replica_idx`; supported values are `DEFAULT`, `FULL`, `NOTHING`, and `INDEX <index-name>`. PostgreSQL applies these settings with `ALTER TABLE`, so the connector account needs ownership of the matching tables.

## Start the capture

```sh
PGHOST=localhost PGUSER=debezium PGPASSWORD=replace-me \
  npx debezium-ts --config ./debezium.json
```

By default, the runner appends records to `./debezium-events.ndjson` and stores offsets in `./debezium-offset.json`. Set `outputPath` and `checkpointPath` in the configuration, or override them with `--output` and `--checkpoint`. The runner resolves checkpoint and output paths before locking, so symlink aliases share the same lock and output identity. The output file is reserved to one running process, and locks left by stopped processes on the same host are reclaimed automatically. The CLI reports snapshot, durable LSN, streaming, and reconnect progress to stderr.

## Snapshots and table selection

Use `snapshotMode: "no-data"` to publish table schemas on first startup without copying row data, then begin the replication stream from the new slot. Set `includeSchemaChanges: false` to start streaming directly from the selected position. Set `tombstonesOnDelete` to `false` to omit delete tombstones. Transaction metadata is enabled with `provideTransactionMetadata`.

Use `snapshotMode: "when-needed"` to take a snapshot on first startup and refresh table state when the saved WAL position is unavailable or its slot is missing, including when that state is detected as streaming starts. You can select this mode when resuming an existing checkpoint. Before replacing an existing slot, the connector confirms that it belongs to this source and is inactive. A new snapshot also replaces an inactive matching slot when no checkpoint is available.

Use `snapshotMode: "always"` to take a fresh initial snapshot every time the connector starts, then stream from that snapshot's consistent LSN.

Use `snapshotMode: "initial-only"` to complete an initial snapshot and return with its slot and checkpoint saved. A subsequent run with the same configuration resumes streaming from the saved LSN.

`snapshotIsolationMode` selects the PostgreSQL transaction isolation level for table snapshots. It defaults to `repeatable-read`, which supports consistent snapshots on both primary and standby servers. Set it to `serializable`, `read-committed`, or `read-uncommitted` to select another PostgreSQL isolation level. Initial snapshots in `serializable` and `repeatable-read` mode import the replication slot's consistent snapshot using repeatable-read isolation. On-demand snapshots use the configured isolation level. The read-committed modes read each table from the state visible when its scan starts. PostgreSQL treats `read-uncommitted` as `read-committed`.

`snapshotBatchSize` defaults to 10,240 rows per fetch, matching the PostgreSQL connector's Debezium default.

Set `snapshotDelayMs` to wait before each new snapshot begins. The delay defaults to `0` and can stagger snapshots when several connectors start together.

Set `tableIncludeList` and `snapshotIncludeCollectionList` together to snapshot only a subset of tables while continuing to stream every table selected by `tableIncludeList`. Snapshot patterns match fully qualified `schema.table` names and use full-name regular-expression matching. The snapshot list applies to initial, initial-only, always, and when-needed snapshots; it does not change streaming selection.

For logical-message-only capture, create an empty publication such as `CREATE PUBLICATION app_messages;`. An initial snapshot completes without table records, and the connector continues with logical decoding messages.

Set `snapshotSelectStatementOverrides` to a map of `schema.table` names and queries to choose the rows that a snapshot reads from a table. Each query must return every captured column. In Connect properties, list the tables in `snapshot.select.statement.overrides` and set `snapshot.select.statement.overrides.<schema>.<table>` for each one.

Set `skipMessagesWithoutChange` to `true` to omit updates that leave all selected value columns unchanged on `REPLICA IDENTITY FULL` tables. Key changes remain emitted; the default is `false`.

## Value conversion

`timePrecisionMode` (Connect: `time.precision.mode`) selects how Connect records represent dates, times, and timestamps. It accepts Debezium's `adaptive` (default), `adaptive_time_microseconds`, `connect`, `isostring`, `microseconds`, and `nanoseconds`. Nanoseconds cover the years 1677 to 2262. A timestamp outside that range becomes null in a nullable column, and the nearest possible value in a required one.

Connect schemas follow the table definition. A `NOT NULL` column has a required field, and a nullable column has an optional one. Defaults of required columns are part of the schema.

`binaryHandlingMode` controls PostgreSQL `BYTEA` values in snapshots and streamed records, including array elements and domains. It defaults to `bytes`, preserving `Buffer` values for custom sinks; the JSON Lines sink serializes binary values as Base64. Set it to `base64`, `base64-url-safe` (without padding), or `hex` to emit strings. Binary arrays with catalog-resolved element types are decoded as nested arrays and use the matching element conversion. Keep the mode consistent when resuming a checkpoint.

`pgoutputDataFormat` controls PostgreSQL row values in the replication stream. It defaults to `text`, matching PostgreSQL and Debezium defaults. Set it to `binary` to request binary transfer for types with a PostgreSQL binary sender; the connector applies its binary converters and preserves unsupported binary values as `Buffer`s. Relation metadata refreshes as schemas change, and streamed text values use the current type mappings. Range and multirange types resolve their subtype from PostgreSQL catalogs and convert supported values to range strings, including when nested in arrays or domains. This option requires PostgreSQL 14 or later. Snapshots continue to use PostgreSQL's SQL text results, so custom types without a binary converter can have different representations in snapshots and streams. The selected format is stored in checkpoint identity.

`pgoutputOrigin` controls which changes PostgreSQL includes in the replication stream. It defaults to `any`, which includes changes regardless of their origin. Set it to `none` to receive only changes without a replication origin, which can help prevent loops in cascaded replication. This option is available on PostgreSQL 16 and later, and is stored in checkpoint identity.

## Recovery and slot safety

If the slot exists but no position is saved, for example because the process was killed during its first snapshot, the connector prints a warning and keeps the slot. It takes a new snapshot and streams from there. With `no-data`, it streams from the position of the slot. The slot must belong to the same database and output plugin, and no other connector may use it.

Set `offsetMismatchStrategy` or Kafka Connect's `offset.mismatch.strategy` to choose how the saved checkpoint and replication slot are reconciled. The default is `trust_offset`, which reports a mismatch when the slot has moved past the saved checkpoint. When PostgreSQL permits, it advances a lagging slot to the checkpoint. `trust_slot` moves the checkpoint forward to the slot position when the slot is ahead, skipping changes between those positions. `trust_greater_lsn` uses the higher position and advances a lagging slot when possible. `no_validation` preserves the saved checkpoint without comparing the two positions.

Set `dropSlotOnStop` or Kafka Connect's `slot.drop.on.stop` to remove the logical replication slot during orderly shutdown when the next run will create a fresh slot; it defaults to `false`. Set `slotFailover` to `true` on PostgreSQL 17 or later to create a failover-enabled logical replication slot that synchronizes to standbys; `slotFailover` defaults to `false`. The connector verifies it is connected to a primary and confirms the slot's failover flag when resuming. Checkpoints include the PostgreSQL system identifier so capture can resume against the same cluster through a new primary address. The standby needs a physical replication slot configured through `primary_slot_name`, `hot_standby_feedback = on`, `sync_replication_slots = on`, and a valid `dbname` in `primary_conninfo`. On the primary, add that physical slot to `synchronized_standby_slots` so logical decoding waits for the standby to receive the WAL. Slot synchronization is asynchronous, so before a planned promotion verify that the connector's logical slot is ready on the candidate standby: `synced` is true, `temporary` is false, and `invalidation_reason` is null in `pg_replication_slots`. See the [PostgreSQL failover guide](https://www.postgresql.org/docs/17/logical-replication-failover.html) and [replication settings](https://www.postgresql.org/docs/17/runtime-config-replication.html) for topology configuration.

`intervalHandlingMode` defaults to `numeric`, which emits approximate microseconds using an average month of `365.25 / 12` days. Set it to `string` to emit exact ISO duration strings in the form `P<years>Y<months>M<days>DT<hours>H<minutes>M<seconds>S`. The selected representation applies to scalar intervals, arrays, and domains in snapshots and streamed records.

`decimalHandlingMode` defaults to `precise`, which represents finite `NUMERIC`/`DECIMAL` values as `{ scale, value }`, where `value` is the unscaled integer in a signed big-endian `Buffer`. The JSON Lines sink encodes this byte value as Base64. PostgreSQL `MONEY` values use the same representation with a fixed scale controlled by `moneyFractionDigits`, which defaults to `2` and accepts integers from `0` to `10`; precise MONEY values round half-up to that scale. The connector reads the database's `lc_monetary` setting to convert localized MONEY text into canonical decimal values. Set `decimalHandlingMode` to `string` to preserve exact decimal text for NUMERIC/DECIMAL and emit canonical decimal text for MONEY, or to `double` to use JavaScript numbers; values outside JavaScript's finite range remain exact text. The selected mode and MONEY scale apply to scalar values, arrays, and domains in snapshots and streamed records, and are stored in checkpoint identity. Special NUMERIC/DECIMAL values remain strings.

You can change filters and value options of a connector that runs through Connect, the Engine, or Debezium Server and keep its offset. The new options apply from the saved position. A checkpoint file of the command-line runner is tied to the options it was created with.

## PostgreSQL data types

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

## Filters and processing limits

`tableIncludeList` and `tableExcludeList` accept arrays of regular-expression strings that match fully qualified `schema.table` names; they are mutually exclusive. Patterns are full-name matches. The selected filter applies to both the initial snapshot and streamed row records within the PostgreSQL publication. For partitioned tables, matches follow the relation name PostgreSQL publishes: the partition root when `publish_via_partition_root` is enabled and the leaf partition by default. `schemaIncludeList` and `schemaExcludeList` select whole schemas in the same way. `columnIncludeList` and `columnExcludeList` accept mutually exclusive arrays of regular-expression strings that match `schema.table.column` names. They filter fields in `before` and `after` values for snapshots and streaming while event keys retain their selected primary or unique key columns. `snapshotBatchSize` controls rows per snapshot fetch. `snapshotLockingMode` defaults to Debezium's `none` mode; set it to `shared` to hold PostgreSQL `ACCESS SHARE` locks on published tables while snapshot metadata and rows are read. These locks allow normal row writes. `snapshotLockTimeoutMs` controls the maximum wait to acquire each lock and defaults to 10,000. Transactions can be of any size: once 16 MiB of encoded events have accumulated, the connector delivers them and keeps reading. The checkpoint moves only at the commit, so a restart in between delivers the transaction again from its first event. `maxTransactionEvents` and `maxTransactionBytes` optionally stop the connector when a transaction has more row, truncate, and transactional logical-message events, or more encoded bytes, than you want to accept; neither has a default. Connect accepts `max.transaction.events` and `max.transaction.bytes` for these limits. `unavailableValuePlaceholder` sets the value for unchanged PostgreSQL TOAST columns and defaults to `__debezium_unavailable_value`; a `hex:` prefix supplies a byte value that the JSON Lines sink writes as base64. `hstoreHandlingMode` defaults to `json`, which emits HSTORE values as JSON strings; set it to `map` for key-value objects or `raw` for PostgreSQL's text representation. The selected mode applies to text and binary values, arrays, and domains, and is stored in checkpoint identity. Set `raw` to continue a checkpoint created before HSTORE conversion was configured. Set `heartbeatIntervalMs` to a positive number to emit heartbeat records at that interval while streaming; it defaults to `0` (disabled). A heartbeat also moves the checkpoint past changes of other tables, so PostgreSQL can remove their WAL while captured tables are quiet. `heartbeatActionQuery` runs a statement in the source database with each heartbeat. Records use the topic `<heartbeatTopicPrefix>.<topicPrefix>`, where `heartbeatTopicPrefix` defaults to `__debezium-heartbeat`, a `{ serverName: topicPrefix }` key, and a `{ ts_ms }` value. Transient network and PostgreSQL availability errors during startup and streaming use exponential backoff with a one-second initial delay; an interrupted initial snapshot restarts from the beginning. Serialization failures (`40001`) and deadlocks (`40P01`) also retry using this policy and restart an interrupted snapshot from the beginning. Streaming backoff resets after a stream has run for 60 seconds. PostgreSQL configuration, permission, TLS certificate, and protocol errors surface immediately. Set `reconnect.initialDelayMs`, `reconnect.maxDelayMs`, and `reconnect.maxRetries` to tune retry behavior.

`skippedOperations` lists streamed operations to leave out: `c`, `u`, `d`, and `t` for truncates. `PostgresConnector` captures all operations by default. The Connect setting `skipped.operations` follows Debezium and skips truncates unless you set it to `none`.

`messageKeyColumns` sets the key columns of tables with semicolon-separated `<table-pattern>:<column>[,<column>...]` rules. Other tables use their primary key.

`messagePrefixIncludeList` and `messagePrefixExcludeList` accept mutually exclusive arrays of anchored regular expressions that select logical decoding message prefixes. The filter applies to transactional and non-transactional messages, and transaction metadata counts only emitted messages.

`TimescaleDb` maps internal chunk topics to hypertable topics and continuous aggregate topics using the TimescaleDB catalog. Configure it with `schema.list` (default `_timescaledb_internal`), `target.topic.prefix` (default `timescaledb`), and transform-scoped `database.hostname`, `database.dbname`, and database authentication settings.

FieldToEmbedding adds a Debezium FloatVector from a string field path. Configure field.source and optionally field.embedding; when field.embedding is omitted, the record value becomes the vector. The built-in OpenAI provider uses openai.api.key, openai.model.name, and the Java-compatible timeout and base URL settings. Register another provider with TransformationRegistry.registerEmbeddingModelFactory.

## Use PostgreSQL from the TypeScript API

```ts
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

## Record format and checkpoints

Each JSON Lines entry contains `topic`, `key`, and `value`. Table topics use `<topicPrefix>.<schema>.<table>`. Row values follow the Debezium envelope with `before`, `after`, `source`, `op`, and processing timestamps. The top-level timestamps describe when the connector handled the record; `source.ts_ms`, `source.ts_us`, and `source.ts_ns` describe the PostgreSQL commit time as Unix epoch values. Snapshot rows and non-transactional logical messages use capture time when PostgreSQL does not provide a commit timestamp. PostgreSQL 14+ logical decoding messages use `<topicPrefix>.message`, include the message prefix and base64 content, and omit `source.schema` and `source.table`. See the [Debezium PostgreSQL event documentation](https://debezium.io/documentation/reference/stable/connectors/postgresql.html) for field semantics.

Initial PostgreSQL snapshots publish one schema-history `CREATE` record per captured table to `<topicPrefix>` before that table's row records. The `no-data` mode publishes these schema records on first startup without copying row data. Records include the table's published columns, primary key columns, native type metadata, defaults, and generated or identity-column flags. Set `includeSchemaChanges: false` or `include.schema.changes=false` to disable these records. Table and column comments are included only when `includeSchemaComments: true` or `include.schema.comments=true` is configured.

When transaction metadata is enabled, the connector emits `BEGIN` and `END` records on `<topicPrefix>.transaction`, plus transaction references on row and logical-message values. Each transaction uses PostgreSQL `BEGIN.final_lsn` in its ID across both boundaries and all change records. Delete records are followed by a null-value tombstone by default. Primary-key updates emit delete and create records with Debezium key-change headers. Row keys use the table's primary key, the selected `REPLICA IDENTITY USING INDEX` index, or a stable unique index for `REPLICA IDENTITY FULL` tables. PostgreSQL `NULLS NOT DISTINCT` indexes can serve as keys when nullable columns are part of a unique key.

The JSON Lines sink syncs each batch before the offset store advances, and checkpoint files use atomic replacement. Delivery is at least once, so consumers can use source LSNs and sequences to recognize replayed records. The connector normalizes common PostgreSQL scalar values: `int8` is an exact JSON integer, `DATE` uses epoch days and Debezium infinity sentinels, `TIME` uses adaptive millisecond or microsecond values, `TIMESTAMP` uses UTC epoch values with Debezium infinity sentinels, and `TIMETZ` and `TIMESTAMPTZ` use UTC ISO 8601 strings at the stored fractional precision. PostgreSQL BC dates and timestamps and wide years are converted with proleptic Gregorian arithmetic. `INTERVAL` uses approximate microseconds with an average month of `365.25 / 12` days, `BIT(1)` is a boolean, longer `BIT` values use little-endian bytes, `HSTORE` defaults to JSON strings with string keys and string-or-null values, and `JSON` and `JSONB` stay as JSON text. Set `hstoreHandlingMode: "map"` for HSTORE values as key-value objects or `"raw"` to retain PostgreSQL's text format. Built-in and user-defined PostgreSQL arrays, including enum and domain arrays, apply the corresponding scalar conversion to each element and follow the element type's PostgreSQL delimiter. Domain columns apply the converter for their base type. Other values use node-postgres type parsers. `stringifyJson()` serializes exact BigInt values as JSON integers, JavaScript `Date` values as ISO 8601 strings, and binary values as base64.

The source worker preserves shared source positions across size-limited writes. PostgreSQL checkpoints advance after the complete transaction is delivered and its offset is persisted. An interrupted delivery can replay records from the last safe checkpoint.

Logical replication slots retain WAL until the connector advances its checkpoint. The connector detects when a saved slot has lost required WAL and gives a recovery message before streaming resumes. Monitor retained WAL and size `pg_wal` capacity for the longest expected gap between connector runs.

## Differences from Debezium for Java

Records were compared with Debezium 3.8.0 for the same changes. These differences are intentional:

- Nullable columns have no default in their schema. A default there would replace an explicit null in consumers. Required columns keep their default, and a computed default such as `now()` becomes zero.
- Composite and `interval[]` columns are kept. Java leaves them out.
- A partitioned table is read once in the initial snapshot, not once for the parent and once for each partition.
- Numeric columns with a negative scale have the correct value.
- Elements of `numeric[]` columns keep their trailing zeros, for example `1.00`.
- `float4` values use their shortest exact form.
- `source.txId` is null in snapshot records.
- After a snapshot, the first entry of `source.sequence` is the snapshot position until the first transaction commits. Java sends null.
- Heartbeats advance the replication slot while captured tables are idle, so changes to other tables do not keep WAL.
