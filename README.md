# Debezium for TypeScript — Change data capture in Node.js

Stream database changes as Debezium-compatible change data capture (CDC) events. Embed the engine in a TypeScript application, manage connectors with a Connect worker or send records directly to a sink. This project is independent of upstream Debezium.

Node.js 22.15+ · [`debezium` on npm](https://www.npmjs.com/package/debezium) · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/debezium/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/debezium/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

Start in a fresh directory. The default package includes SQLite and the embedded engine.

```sh
npm install debezium
```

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

Run `node sqlite-capture.mjs`. The first run prints schema events and an `r` snapshot event for order 1. Keep the process running to [follow inserts, updates and deletes](https://github.com/Lakehouse-Typescript/debezium/blob/main/GUIDE.md#follow-live-sqlite-changes). Press Ctrl+C to close the engine and save progress.

## Source connectors

See the [connector guide](https://github.com/Lakehouse-Typescript/debezium/blob/main/GUIDE.md#source-connectors) for PostgreSQL, MySQL, MariaDB, SQL Server, MongoDB, Oracle and CockroachDB. Each connector delivers records at least once. Apply updates by key to handle replay after a restart.

[Setup and examples](https://github.com/Lakehouse-Typescript/debezium/blob/main/GUIDE.md) · [Engine](https://github.com/Lakehouse-Typescript/debezium/blob/main/docs/engine.md) · [Sinks](https://github.com/Lakehouse-Typescript/debezium/blob/main/docs/sinks.md) · [Development](https://github.com/Lakehouse-Typescript/debezium/blob/main/docs/development.md)
