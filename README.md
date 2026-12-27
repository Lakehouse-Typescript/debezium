# Debezium for TypeScript — Change data capture

Stream database changes as Debezium-compatible change data capture (CDC) events in TypeScript. Run a source connector in the embedded Engine, start a Connect-style worker, or use the Server to send records to a sink. This toolkit is maintained independently of upstream Debezium.

Node.js 22.15.0+ · [`debezium` on npm][lh-pkg] · [Ecosystem][lh-hub]

[Quick start](#quick-start) · [Source connectors](#source-connectors) · [Features](https://github.com/Lakehouse-Typescript/debezium/blob/main/FEATURES.md) · [Guides](#documentation) · [Development](#development) · [License](#license)

## Quick start

Capture a SQLite order, follow live changes, then resume from a saved offset.
Use Node.js 22.15 or later. The example runs in one process.

```sh
npm install debezium
```

The default installation includes SQLite, the embedded Engine and the `debezium`
CLI, also available as `debezium-ts` and `debezium-typescript`. For PostgreSQL
capture, install its clients alongside the package.

```sh
npm install debezium pg pg-logical-replication
```

See the [installation guide](https://github.com/Lakehouse-Typescript/debezium/blob/main/docs/installation.md)
for the clients used by each connector and sink.

### SQLite

Use a new directory for the first run. Save this as `sqlite-capture.mjs`
and keep `app.db` and `capture-offsets.json` together for the restart below.
The database holds the orders and the offset file tracks capture progress.

```js
import { DatabaseSync } from 'node:sqlite';
import { DebeziumEngine } from 'debezium/engine';
import { SqliteSourceConnector } from 'debezium/sqlite';
import { FileSourceOffsetStore } from 'debezium/connect';

const db = new DatabaseSync('./app.db');
db.exec(`CREATE TABLE IF NOT EXISTS orders (id INTEGER PRIMARY KEY, amount INTEGER NOT NULL);
  INSERT OR IGNORE INTO orders VALUES (1, 12);`);
db.close();

const offsets = await FileSourceOffsetStore.open('./capture-offsets.json');
const engine = DebeziumEngine.builder({
  connector: new SqliteSourceConnector({ databaseFilePath: './app.db', topicPrefix: 'app' }),
  offsets,
}).notifying((record) => {
  const value = record.value;
  const operation = value == null ? 'tombstone'
    : typeof value === 'object' && 'get' in value &&
      typeof value.get === 'function' && record.valueSchema?.field('op')
      ? value.get('op') : 'schema';
  console.log(record.topic, operation);
}).build();

const stop = () => { void engine.stop(); };
process.once('SIGINT', stop);
try {
  await engine.run();
} finally {
  process.off('SIGINT', stop);
}
```

Run `node sqlite-capture.mjs`. The first run prints schema events for the table definition and an `r` snapshot event for order 1. In another terminal in the same directory, run:

```sh
node -e "const db = new (require('node:sqlite').DatabaseSync)('./app.db'); db.exec('INSERT INTO orders VALUES (2, 20); UPDATE orders SET amount = 25 WHERE id = 2; DELETE FROM orders WHERE id = 2;'); db.close()"
```

Look for `c` (create), `u` (update), `d` (delete), and a tombstone. A tombstone carries the deleted key and a null value so compacted topics can remove the key.

### Verify a restart

Press Ctrl+C. The engine closes the offset store during shutdown. Run `node sqlite-capture.mjs` again in the same directory, then run this in the second terminal:

```sh
node -e "const db = new (require('node:sqlite').DatabaseSync)('./app.db'); db.exec('UPDATE orders SET amount = amount + 1 WHERE id = 1'); db.close()"
```

The engine resumes from the saved offset and prints a new `u` event. An interruption between applying a change and saving the offset can replay that change. Apply the new row state by primary key and treat repeated deletes as successful.

### PostgreSQL

The `debezium-ts` command captures PostgreSQL changes and writes them to a local JSON Lines file. First, prepare PostgreSQL with the [PostgreSQL setup guide](https://github.com/Lakehouse-Typescript/debezium/blob/main/docs/postgresql.md#postgresql-setup).

Create `debezium.json`:

```json
{
  "connection": { "database": "app" },
  "pluginName": "pgoutput",
  "slotName": "app_slot",
  "publicationName": "app_publication",
  "topicPrefix": "app",
  "snapshotMode": "initial"
}
```

Run the capture with your PostgreSQL connection settings:

```sh
PGHOST=localhost PGUSER=debezium PGPASSWORD=replace-me \
  npx debezium --config ./debezium.json
```

The runner writes records to `./debezium-events.ndjson` and saves progress in `./debezium-offset.json`. Configure custom paths in `debezium.json` or pass `--output` and `--checkpoint`.

For an Elasticsearch sink, `batch.size` controls how many records trigger
a bulk request. With a size of 500, a delivery of 1,200 distinct inserts
fills two batches and leaves 200 for the next delivery or flush. Flush
before committing the corresponding source offsets.

## Source connectors

| Database | Change source | Guide |
| --- | --- | --- |
| PostgreSQL | Logical replication with `pgoutput` or `decoderbufs` | [PostgreSQL](https://github.com/Lakehouse-Typescript/debezium/blob/main/docs/postgresql.md) |
| MySQL and MariaDB | Binary log | [Source connectors](https://github.com/Lakehouse-Typescript/debezium/blob/main/docs/source-connectors.md#mysql-and-mariadb) |
| SQLite | Transactional triggers and a local change log | [Source connectors](https://github.com/Lakehouse-Typescript/debezium/blob/main/docs/source-connectors.md#sqlite-source-connector) |
| CockroachDB | Changefeeds | [Source connectors](https://github.com/Lakehouse-Typescript/debezium/blob/main/docs/source-connectors.md#cockroachdb-source-connector) |
| SQL Server | Change Data Capture | [Source connectors](https://github.com/Lakehouse-Typescript/debezium/blob/main/docs/source-connectors.md#sql-server-source-connector) |
| Oracle | LogMiner or OpenLogReplicator | [Source connectors](https://github.com/Lakehouse-Typescript/debezium/blob/main/docs/source-connectors.md#oracle-source-connector) |
| MongoDB | Change streams | [Source connectors](https://github.com/Lakehouse-Typescript/debezium/blob/main/docs/source-connectors.md#mongodb-source-connector) |

### What is tested against real databases

| Connector | How it is tested |
| --- | --- |
| PostgreSQL | Live servers, and records compared with Debezium 3.8.0 for Java |
| MySQL | Live servers using both minimal and full row metadata in the binary log |
| SQLite | Real database files |
| JDBC sink | Live PostgreSQL and MySQL servers |
| MongoDB | Stand-ins for the server, plus one live test that needs your own replica set |
| MariaDB, SQL Server, Oracle, CockroachDB, and Elasticsearch | Stand-ins for the server only |

Try connectors in the last two rows against a copy of your database before you rely on them. All connectors deliver records at least once, so a consumer can see a record again after a restart.

## Choose how to run it

| API | Use it when you want to… | Guide |
| --- | --- | --- |
| PostgreSQL CLI | Capture PostgreSQL changes into a local file | [PostgreSQL guide](https://github.com/Lakehouse-Typescript/debezium/blob/main/docs/postgresql.md) |
| Embedded Engine | Receive records in a TypeScript application | [Engine guide](https://github.com/Lakehouse-Typescript/debezium/blob/main/docs/engine.md) |
| Connect worker | Manage connectors and tasks through a REST API | [Connect worker guide](https://github.com/Lakehouse-Typescript/debezium/blob/main/docs/connect-worker.md) |
| Debezium Server | Run a source-to-sink pipeline | [Engine and Server guide](https://github.com/Lakehouse-Typescript/debezium/blob/main/docs/engine.md) |

Built-in sinks include Kafka, JDBC databases, MongoDB, Elasticsearch, Redis Streams, NATS JetStream, RabbitMQ, Google Cloud Pub/Sub, and other destinations. See the [sink guide](https://github.com/Lakehouse-Typescript/debezium/blob/main/docs/sinks.md) for the complete list.

## Documentation

- [All guides](https://github.com/Lakehouse-Typescript/debezium/tree/main/docs)
- [Installation](https://github.com/Lakehouse-Typescript/debezium/blob/main/docs/installation.md)
- [Source connectors](https://github.com/Lakehouse-Typescript/debezium/blob/main/docs/source-connectors.md)
- [Checkpoints and schema history](https://github.com/Lakehouse-Typescript/debezium/blob/main/docs/storage.md)
- [Event formats and topic names](https://github.com/Lakehouse-Typescript/debezium/blob/main/docs/data-format-and-routing.md)
- [Record transformations](https://github.com/Lakehouse-Typescript/debezium/blob/main/docs/transformations.md)
- [Schema Registry converters](https://github.com/Lakehouse-Typescript/debezium/blob/main/docs/schema-registry.md)
- [Development](https://github.com/Lakehouse-Typescript/debezium/blob/main/docs/development.md)

## Package entry points

Import a connector or API from the package root or a focused subpath, such as `debezium/postgres`, `debezium/sqlite`, `debezium/engine`, `debezium/connect`, or `debezium/server`.

```ts
import { DebeziumEngine } from 'debezium/engine';
import { PostgresSourceConnector } from 'debezium/postgres';
```

## Resource cleanup

Use `await using` with `ConnectWorker`, `ConnectRestApi` and `DebeziumServerApi` to call
`close()` on scope exit. Use `await using` with `DebeziumEngine` and `DebeziumServer` to
call `stop()` on scope exit.

Declare a worker before its REST API so the listener stops accepting requests before the
worker closes.

## Narrow caught errors

Import `isDebeziumError` from `debezium` or `debezium/errors`.
`isDebeziumError(error)` narrows a caught value to `DebeziumError`. Subclasses
match too, so a connector can handle these failures together.

## Development

Build and check the package from a local checkout.

```sh
npm install
npm run build
npm run typecheck
npm test
```

### Check PostgreSQL batch offsets

A trailing empty transaction can advance the checkpoint while the last
emitted record keeps its own offset. The local cases check both positions and
validate the streaming batch limits.

```sh
npm run build
node --test test/postgres-streaming-batch.test.mjs
```

## License

Apache-2.0

[lh-pkg]: https://www.npmjs.com/package/debezium
[lh-hub]: https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs
