# Source connectors

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Source connectors read database changes and produce Debezium-compatible records. The examples below show the available connectors and the setup each one needs.

| Database | Change source | Minimum setup |
| --- | --- | --- |
| PostgreSQL | Logical replication | Enable logical decoding and create a publication for `pgoutput`. |
| MySQL and MariaDB | Binary log | Enable row-based binary logging and grant the connector access to captured tables. |
| SQLite | Trigger-backed change log | Give the connector read and write access to the database file. |
| CockroachDB | Changefeeds | Enable changefeeds and grant access to the selected database and tables. |
| SQL Server | Change Data Capture | Enable CDC for the database and captured tables. |
| Oracle | Redo logs | Configure archived logs, supplemental logging, and LogMiner access. |
| MongoDB | Change streams | Use a replica set or sharded cluster. |

## Requirements

- Node.js 22.15 or later.
- A SQLite database file the connector can read and write. The connector installs triggers and compacts committed log rows.
- PostgreSQL 10 or later for `pgoutput`, or PostgreSQL 9.4 or later for `decoderbufs`, with logical decoding enabled.
- PostgreSQL 13 or later for `read.only` incremental snapshots.
- Install the server-side `decoderbufs` output plugin when using the default or selecting `decoderbufs` explicitly.
- MySQL or MariaDB with binary logging enabled, **binlog_format=ROW**, and **binlog_row_image=FULL** for complete before and after row values. The capture account needs `SELECT`, `REPLICATION SLAVE`, `REPLICATION CLIENT`, and `SHOW DATABASES`. It also needs `RELOAD` for the global read lock that an initial snapshot takes.
- SQL Server with Change Data Capture enabled for the database and each captured table, with the CDC capture process running.
- MongoDB deployed as a replica set or sharded cluster with change streams enabled and an account that can list selected databases and collections.
- Oracle Database 12.1 or later, with archived redo logs, supplemental logging, and LogMiner access configured for the capture account.
- A PostgreSQL database created with UTF8 encoding.
- A PostgreSQL publication for `pgoutput`, with database creation privileges when `publicationAutoCreateMode` is enabled. With `decoderbufs`, table filters select tables directly from PostgreSQL catalogs. The login role needs replication and table read access.

## Snapshot signals

PostgreSQL, MySQL, MariaDB, SQL Server, Oracle, and MongoDB run incremental snapshots when they receive an `execute-snapshot` signal. Each connector reports the outcome consistently.

- A `DEBEZIUM_SIGNAL_IGNORED` warning identifies skipped signals, such as a selection matching zero tables.
- A `DEBEZIUM_SNAPSHOT_SKIPPED` warning identifies snapshots skipped before the first row, such as an invalid filter or a dropped table.
- A snapshot that fails after its first row stops the connector with the error, because rows would be missing. It continues at the same row after a restart. Lost connections are retried first.

## CockroachDB source connector

The CockroachDB connector reads changefeeds through sinkless SQL streaming or Kafka. It can reuse matching feeds after a restart and recover stale cursors with `when_needed` mode. It also supports grouped feeds, changefeed tuning, PEM-based transport security, and resolved timestamp offsets.

A relative `initialCursor` such as `-1h` counts from the moment the connector is created. Reconnects keep that time, and a saved offset takes precedence.

A changefeed only contains the previous row when it runs with the `diff` option. By default, `before` is null and an update can arrive as a create. A feed that stops with a permanent error fails the connector with the reason that CockroachDB gives.

## SQLite source connector

The SQLite connector uses Node's built-in node:sqlite API. It enables WAL mode and installs AFTER INSERT, AFTER UPDATE, and AFTER DELETE triggers on captured tables. Each capture writes changes to its own log in the application transaction. An initial snapshot uses a consistent read transaction, then the connector streams rows by their increasing change_id.

Capture follows ordinary tables in the main database, including `WITHOUT ROWID` tables. SQLite manages virtual tables and their shadow tables separately. For databases with full-text indexes, use a Node.js build with the matching SQLite module enabled so SQLite can identify the index storage.

Once the log contains `logCompactionThreshold` acknowledged rows (10,000 by default), the connector flushes the checkpoint and deletes rows through that position. During a snapshot, cleanup waits until the read transaction ends. Changes written after the snapshot boundary stay in the log for streaming.

In default initial mode, SQLite flushes the acknowledged snapshot boundary before sending rows and again on completion. If delivery stops partway through, it takes a fresh snapshot and replays the log from the original boundary. This preserves deletes and key changes during downtime. Consumers may see duplicate events and should apply changes in order by key.

Enable `PRAGMA recursive_triggers = ON` on each application connection that uses `INSERT OR REPLACE`. SQLite then invokes the delete trigger for the replaced row, and capture emits its delete and insert events. The connector waits asynchronously for application write transactions to finish before reconciling capture state.

```ts
import { SqliteSourceConnector } from 'debezium/sqlite';

const connector = new SqliteSourceConnector({
  databaseFilePath: '/var/lib/app/app.db',
  topicPrefix: 'app',
  snapshotMode: 'initial',
  tableIncludeList: ['orders', 'customers'],
  cdcLogBatchSize: 1000,
  logCompactionThreshold: 10000,
});
```

snapshotMode accepts initial (default), initial_only, always, and no_data. Table filters match SQLite table names, and column filters match table.column names. The connector emits the standard Debezium envelope, uses table primary keys for event keys, and produces delete tombstones by default. SQLite column affinities map to Connect INT64, FLOAT64, STRING, and BYTES values. DATE, DATETIME, TIMESTAMP, and TIME columns use STRING values. INT64 values are bigint. Use INTEGER or TEXT for exact large integers in NUMERIC columns. Configure eventConvertingFailureHandlingMode as fail, warn, or skip to select how affinity mismatches are handled.

The SQLite task's `poll()` waits for a batch or cancellation. After a batch is returned, mark its records processed and call `commit()` before polling again. The Engine and Connect worker handle this sequence automatically. Use `stringifyJson` to serialize records containing bigint values.

Each topic prefix identifies a capture by default. Set `captureId` to run independent captures with the same prefix, and keep that value with the corresponding offset store. A capture has one active owner at a time. Its log and triggers remain in the database while it is stopped so it can resume.

With `snapshotMode: 'no_data'`, a new capture starts with the changes made
after its triggers are installed. Use the same capture and offset store to
retry a failed first delivery. An empty or missing offset replays the
capture's retained log, including changes made while it was stopped. A fresh
`captureId` starts an independent log for future changes.

After compaction, replay covers the changes retained after the compacted
boundary. Clearing offsets can replay previously delivered changes. For a
saved offset older than that boundary, restore a matching database and
offset pair or use `snapshotMode: 'always'` to capture the current rows.

When upgrading a capture that used the shared `_debezium_cdc_log`, stop the old connector and set `adoptLegacyLog: true` for the capture that owns that log. Only one capture can adopt it. The Connect settings are `capture.id` and `adopt.legacy.log`.

The default `schemaChangeMode: 'snapshot'` reconciles changed tables while
capture is running or when it resumes. Set `schemaChangeMode: 'fail'` to
coordinate schema changes with a fresh `snapshotMode: 'always'` run. The
Connect setting is `schema.change.mode`.

Reconciliation preserves pre-DDL events with their original schemas, emits a
schema event, and stages a snapshot of each affected table in the capture
log. An insert after ADD COLUMN can reach an old trigger before the connector
rebuilds it. When the captured row is still present, the snapshot delivers
the complete row in one event, including the new columns.
Rows that disappeared or changed before reconciliation keep their original
events. Delivery resumes from the last acknowledged change ID after a restart.
Tables that were dropped or recreated also emit a drop event so downstream
consumers can clear their previous state. Consumers should apply snapshot
records as upserts. The table snapshot is taken in a write transaction, so
large tables can temporarily delay application writes. Changes made before
capture triggers were installed are represented by the current table state.

SQLite rejects `ALTER TABLE ... DROP COLUMN` while a trigger uses the column,
and the capture triggers use every column. Drop the table's `__debezium_cdc_*`
triggers in the same transaction as the column. The connector then reinstalls
them and sends a new snapshot of the table.

An update that changes the primary key arrives as a delete of the old key and a
create of the new one, linked by `__debezium.newkey` and `__debezium.oldkey`
headers.

Keep the full SQLite offset together with the corresponding database backup.
The connector checks both the numeric `change_id` and its `change_token` on
restart, so a restored copy that reuses an ID for another write is detected.
Compaction keeps the last committed ID and token together with the remaining
log. You can replay from that boundary or any retained change.

When upgrading a per-capture offset that predates `change_token`, run once
with `snapshotMode: 'always'` and then return to your normal setting. For a
history mismatch, restore a matching database and offset pair or take a fresh
snapshot. A snapshot sends current rows as upserts. Rebuild or reconcile the
destination to clear keys that disappeared from the source.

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

The connector emits table topics as `<topicPrefix>.<database>.<schema>.<table>` and transaction records to `<topicPrefix>.transaction`. Table filters use full-match regular expressions against `<schema>.<table>` or `<database>.<schema>.<table>` names. One connector captures one database. In Connect properties, name it with `database.names` as in Debezium, or with `database.dbname`. Initial snapshots publish one schema-history `CREATE` record per captured table to `<topicPrefix>` before row records. On first startup, `snapshotMode: "no_data"` and the recovery modes publish table schemas only. Set `includeSchemaChanges: false` or `include.schema.changes=false` to begin those modes directly from the current CDC position. Set `includeSchemaComments: true` or `include.schema.comments=true` to include SQL Server extended-property comments.

Set `dataQueryMode` to `direct` (the default) to read CDC change tables or `function` to read through SQL Server CDC functions. `streamingFetchSize` controls the number of changes fetched per table page; its default of `0` reads each full table range in one page. Positive values fetch multiple pages as needed and merge the results in transaction order. Kafka Connect accepts the equivalent `data.query.mode` and `streaming.fetch.size` properties.

`snapshotMode` accepts `initial` (default), `initial_only`, `no_data`, `always`, `never`, `recovery`, `when_needed`, and `when_needed_no_data`. `recovery` starts at the current CDC position. `when_needed` snapshots on first startup and refreshes when the saved LSN falls outside retention for every captured table. `when_needed_no_data` starts at the current position on first startup and resets to the current position if CDC retention passes the saved LSN. `snapshotIsolationMode` accepts `repeatable_read` (default), `snapshot`, `read_committed`, `read_uncommitted`, and `exclusive`. Enable `ALLOW_SNAPSHOT_ISOLATION` on the database when selecting `snapshot`. `dataQueryMode` selects `direct` CDC-table queries (default) or CDC query functions. `snapshotFetchSize` defaults to 1,000 rows. `maxTransactionsPerIteration` defaults to 500 complete transactions; set it to `0` to read through the current CDC LSN in one iteration.

A captured table can have two capture instances, which is how SQL Server maintains continuous capture across a schema change. The connector reads the older instance up to the start of the newer one, publishes the new schema, and continues with the newer one. A new instance is picked up while the connector runs.

An update of the primary key arrives as a delete of the old key and a create of the new one, linked by `__debezium.newkey` and `__debezium.oldkey` headers. Connection errors, deadlocks, and failovers trigger unlimited retries by default. Set `reconnect.maxRetries` or `errors.max.retries` to cap the number of attempts.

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

The connector emits table topics as `<topicPrefix>.<schema>.<table>`, schema-history records to `<topicPrefix>`, and optional transaction records to `<topicPrefix>.transaction`. Snapshot and live table DDL publish `CREATE`, `ALTER`, `DROP`, and `TRUNCATE` history records. Snapshot records include Oracle table DDL, column type and default metadata, primary keys, identity and virtual-column flags, and optional comments. Schema history is enabled by default. Set `includeSchemaChanges: false` or `include.schema.changes=false` to disable it. Set `includeSchemaComments: true` or `include.schema.comments=true` to include table and column comments. `decimalHandlingMode` and `decimal.handling.mode` accept `precise` (default), `string`, and `double`; `intervalHandlingMode` and `interval.handling.mode` accept `numeric` (default, microseconds) and `string` (ISO 8601). Native Oracle JSON columns use the Debezium JSON logical schema. `snapshotMode` accepts `initial` (default), `initial_only`, `always`, `no_data`, `recovery`, and `when_needed`. The `no_data` and `recovery` modes publish only schema records. `recovery` then starts mining from the current SCN. `when_needed` snapshots on first startup and refreshes if the saved SCN is older than the available redo range. `transactionSnapshotBoundaryMode` defaults to `skip`; set it to `transaction_view_only` to resume transactions that are active when the snapshot SCN is captured. `logMiningBufferTrackStartTimestamp` and `logMiningBufferTrackCommitTimestamp` default to `true` and include transaction timing in source metadata. `snapshotFetchSize` controls snapshot page size; `logMiningPollIntervalMs` controls the wait between mining passes.

Kafka Connect also accepts `database.url` with an Oracle JDBC URL, TNS alias, Easy Connect string, or connect descriptor. JDBC service URLs and SID URLs are translated to node-oracledb connection strings. Set `database.dbname` and `database.user` with either connection form. When `database.url` is absent, configure `database.hostname` and the connector uses Java's default listener port, `1528`. Set `database.connection.adapter=OLR` with `openlogreplicator.source`, `openlogreplicator.host`, and `openlogreplicator.port` to stream through OpenLogReplicator. `query.fetch.size` defaults to `10,000` buffered rows per query; set it to `0` to use the driver default. `snapshot.fetch.size` independently controls the number of rows in each snapshot page. `database.query.timeout.ms` defaults to 600,000 milliseconds per database operation; set it to `0` to allow long-running operations.

LogMiner returns only the columns that a statement changed. The connector completes each row from earlier changes of the same transaction, or else with a flashback query. Enable supplemental logging for all captured columns to eliminate those queries. Flashback queries require retained undo data, and capture stops with an error if that data expires. The connector excludes changes rolled back to a savepoint.

`NUMBER` columns with an omitted scale use a decimal that carries its own scale. `INTEGER` uses an exact decimal, and `DATE` and `TIMESTAMP` use epoch values as in Debezium. Capture excludes changes made solely to `LOB` contents through `DBMS_LOB`.

For consistent capture on busy databases, check the instance and mining timeout.

- Use a single Oracle instance for LogMiner capture. On Real Application Clusters, the connector reads open transactions from only one instance and can miss changes on others. It logs `DEBEZIUM_ORACLE_RAC` when it detects multiple redo threads.
- Each mining pass reads up to the current SCN. If the connector is far behind and a pass takes longer than `queryTimeoutMs`, raise that limit or set it to `0`.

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

## MySQL and MariaDB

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

Use **MariaDbSourceConnector** from **debezium/mariadb** for MariaDB. The first run takes a consistent snapshot by default, then streams from its captured binlog position. Snapshot records use the Debezium `read` operation and carry resumable snapshot markers. Later runs resume from the last acknowledged snapshot marker, GTID set, or binlog file and position. `snapshotMode` accepts `initial` (default), `initial_only`, `always`, `no_data`, `when_needed`, `recovery`, and `never`; `initial_only` completes the snapshot and stops, while `always` takes a fresh snapshot at each start. `when_needed` snapshots on first startup and refreshes from a new consistent position if the saved position has been purged. `recovery` uses the saved binlog position when available, or starts from the current position for a new connector, skipping the data snapshot. Set `ignoreGtidOnRecovery: true` to prioritize the saved binlog file and position over the GTID set. `never` is an alias for `no_data`. Set `provideTransactionMetadata: true` to emit BEGIN/END records to `<topicPrefix>.transaction` and transaction blocks on change events. Schema-change records are enabled by default and use `<topicPrefix>`; set `includeSchemaChanges: false` or `include.schema.changes=false` to disable them. Snapshot table schemas and recognized `CREATE`, `ALTER`, `DROP`, and database DDL records include source and table metadata. Tune `snapshotFetchSize` to control rows fetched per query. Records are sent through the shared engine, server, or Connect source worker APIs.

The connector retries transient binlog disconnects from the last delivered position. Configure `reconnect.initialDelayMs`, `reconnect.maxDelayMs`, and `reconnect.maxRetries` to control backoff. The defaults are 1 second, 30 seconds, and unlimited retries. The Connect setting is `errors.max.retries`.

### Table changes

The connector reads each row with the table definition that was valid when the row was written. It takes the definition from the server when `binlog_row_metadata=FULL`, and otherwise from the schema history. Keep the history in a store that survives a restart, such as a file or a Kafka topic. With the default `MINIMAL` metadata, reading tables altered during downtime requires persistent schema history. The default store lasts for the lifetime of the process. See [Checkpoints and schema history](storage.md#mysql-and-mariadb-schema-history).

### Snapshot locks

`snapshotLockingMode` sets how long a snapshot holds the global read lock. `minimal` (default) holds it until the snapshot has its position, `extended` holds it until the snapshot is complete, and `none` uses a lock-free snapshot. `snapshotLockTimeoutMs` limits the wait for the lock and defaults to 10 seconds. Accounts with the `RELOAD` privilege can acquire the lock. Other accounts use lock-free snapshots. Changes made during startup can then arrive twice.

Set `snapshotIncludeCollectionList` to snapshot only some of the captured tables. Set `snapshotSelectStatementOverrides` to a map of `<database>.<table>` names and queries to snapshot only some rows of a table.

### Values

Values follow Debezium's MySQL connector:

| MySQL type | Value |
| --- | --- |
| `DATETIME(0)` to `DATETIME(3)` | Epoch milliseconds |
| `DATETIME(4)` to `DATETIME(6)` | Epoch microseconds |
| `TIMESTAMP` | UTC text such as `2024-05-01T10:00:00Z` |
| `TIME` | Microseconds since midnight |
| `DECIMAL` | Exact decimal |
| `BIGINT UNSIGNED` | Exact decimal |
| `BIT(1)`, `BIT(n)` | Boolean, bytes with the lowest bits first |
| `ENUM`, `SET` | Label text, with the allowed labels in the schema |
| `JSON` | JSON text |

`timePrecisionMode`, `decimalHandlingMode`, `bigintUnsignedHandlingMode`, and `binaryHandlingMode` select other representations. Java Debezium sends `BIGINT UNSIGNED` as a signed `long` unless configured otherwise. Set `bigintUnsignedHandlingMode: 'long'` for the same result, with a maximum signed value of 9223372036854775807.

`columnIncludeList` and `columnExcludeList` select columns by `<database>.<table>.<column>`. Key columns always stay in the record key. `skippedOperations` leaves out streamed operations and defaults to truncates.

### Secure connections

In Connect properties, `database.ssl.mode` defaults to `preferred`, which uses TLS when the server offers it. `required` enforces encryption alone. For certificate verification, use `verify_ca` or `verify_identity` with `database.sslrootcert`. In TypeScript, TLS is also used when the server offers it. Pass `ssl` in `connection`, as for `mysql2`, to require it and check the certificate, or set `preferTls: false` to select plaintext.

### Heartbeats

Set `heartbeatIntervalMs` to send a heartbeat record at an interval. This moves the saved position forward while captured tables are quiet, so that it still exists in the binlog after a restart. `heartbeatActionQuery` runs a statement in the source database with each heartbeat.

### Delivery and limits

Delivery is at least once. Transactions can have any size: rows are sent while the transaction is still being read, and a restart in the middle sends the start of the transaction again. Set `maxTransactionEvents` to reject larger transactions, and `maxQueueSize` to change how many records may wait for delivery.

For row capture, use row-based logging, disable `binlog_transaction_compression`, and omit `PARTIAL_JSON` from `binlog_row_value_options`. Transaction compression or partial JSON stops capture with a diagnostic. The connector warns and skips changes logged with `binlog_format=STATEMENT`. It sends XA changes at transaction preparation.

### Incremental snapshots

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

### Record keys and metadata

Set `binlog.metadata.based.schema=true`, or `binlogMetadataBasedSchema: true` in the TypeScript API, to read column schemas and primary keys only from the binlog. This mode requires `binlog_row_metadata=FULL` and reads schemas directly from the binlog, independently of schema history. The default is `false`.

`message.key.columns` accepts semicolon-separated `<table-pattern>:<column>[,<column>...]` rules and applies them to snapshot and streaming record keys. If both the primary key and the rule are absent, the table produces keyless records.

## MongoDB TypeScript example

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

The first run snapshots selected collections and then streams from its captured change-stream position. Offsets preserve BSON resume tokens; `snapshotMode` accepts `initial` (default), `initial_only`, `always`, `no_data`, `when_needed`, and `never`. `captureScope` selects `deployment` (default), `database`, or `collection`; set `captureTarget` to a database name for database scope or `database.collection` for collection scope. `postImageMode` selects `off`, `lookup` (default), `post_image`, or `post_image_required`; `preImageMode` selects `off`, `when_available`, or `required`. The Connect config path accepts Java-compatible `capture.mode.post.image`, `capture.mode.pre.image`, and `json.serialization.mode` properties, including legacy `capture.mode` combinations. `jsonSerializationMode` accepts `legacy`, `strict`, `extended`, `canonical`, and `relaxed`; `fullDocumentBeforeChange` remains available for existing TypeScript configurations.

Keys and documents have the same text as in Debezium for Java, including spaces, so both connectors can write to the same compacted topics. There are two exceptions. In `relaxed` mode, integers above 2^53 in documents are written as `{"$numberLong": "…"}`, because `JSON.parse` would change a plain number of that size. `NaN` and `Infinity` are always written as `{"$numberDouble": "…"}`, to keep the output valid JSON while preserving these values. The MongoDB driver for Node.js also reads a DBRef whose collection name contains one dot, such as `fs.files`, as database `fs` and collection `files`.

`MongoToRelationalMapper` converts Extended JSON before/after values into shared Connect struct schemas. Configure `schema.mapping.<database>.<collection>` with a JSON field mapping to select fixed output fields and BSON types, or use inferred schemas for the full document. `json.output.mode` selects input-preserving or canonical Extended JSON for fields mapped as `io.debezium.data.Json`.

## Connect data API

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

## Relational custom converters and column mappings

MySQL, MariaDB, PostgreSQL, Oracle, and SQL Server apply a shared relational conversion pipeline to row fields and keys. Configure converter aliases with `converters` and `<alias>.type`, as in Debezium. The connector strips the shared prefix before passing settings to `configure()`. The longer form `custom.converter.<alias>.type` works as well. A type can name a registered TypeScript factory or an ESM module whose default export (or named `CustomConverter` export) implements `configure()` and `converterFor()`:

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

Pass this registry as `registry` to `DebeziumEngine.builder` to use the registered factory. Set `converters: 'trim'` with `'trim.type': 'trim-string'` in the connector config. For an ESM module, set the type to its resolvable package or module specifier. Converter metadata includes column name, collection, JDBC and native types, length, scale, optionality, default value, charset, and comment.

Column mappings use Java-compatible properties such as `column.truncate.to.<N>.chars`, `column.mask.with.<N>.chars`, `column.mask.hash.<algorithm>.with.salt.<salt>`, and `column.mask.hash.v2.<algorithm>.with.salt.<salt>`. `column.propagate.source.type` and `datatype.propagate.source.type` add source type, length, scale, column name, and comment to schema parameters. Each property value accepts comma-separated, case-insensitive regular-expression selectors, with `\,` to include a comma in one selector. Column selectors match fully qualified collection and column names, and datatype selectors match collection and source type names. A custom converter first produces the field schema and value, after which the configured column mapper is applied.
