# Debezium for TypeScript - Stream database changes as CDC events in Node.js

Stream inserts, updates and deletes from a database as Debezium-compatible events in Node.js. Embed the engine in a TypeScript app, manage connectors with a Connect worker or send records directly to a sink. This project is independent of upstream Debezium.

Node.js 22.15+ · [`debezium` on npm](https://www.npmjs.com/package/debezium) · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/debezium/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/debezium/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

Capture an order from SQLite and resume from a saved offset. Start in a fresh directory and install the embedded engine and SQLite connector together.

```sh
npm install debezium
```

### SQLite

Save this as `sqlite-capture.mjs`. It creates an `orders` table in `app.db`,
inserts one order and starts watching the table for changes.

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

Run `node sqlite-capture.mjs`. You’ll see `app schema`, then `app.orders r`. The `r` is a snapshot read of the order that was already in the table.

Leave the process running and [try an insert, update and delete](https://github.com/Lakehouse-Typescript/debezium/blob/main/GUIDE.md#follow-live-sqlite-changes) from a second terminal. You’ll see `c`, `u` and `d` as those changes arrive.

Press `Ctrl+C` to save your place and stop the engine. Keep `app.db` and `capture-offsets.json` together, then rerun `node sqlite-capture.mjs` in the same directory to resume from the saved offset.

## Source connectors

See the [connector guide](https://github.com/Lakehouse-Typescript/debezium/blob/main/GUIDE.md#source-connectors) for PostgreSQL, MySQL, MariaDB, SQL Server, MongoDB, Oracle and CockroachDB. Delivery is at least once, so a restart can replay a change. Apply updates by primary key to keep the result consistent.

## Command line

Run `npx debezium --help` to see available options. Run `npx debezium --version` to check the installed version.

The CLI keeps connector settings, offsets and events in separate files. Use `--checkpoint` to resume a capture and `--output` to save JSON Lines. Follow an update through the [order sync](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/order-changes.md).

[Setup and examples](https://github.com/Lakehouse-Typescript/debezium/blob/main/GUIDE.md) · [Engine](https://github.com/Lakehouse-Typescript/debezium/blob/main/docs/engine.md) · [Sinks](https://github.com/Lakehouse-Typescript/debezium/blob/main/docs/sinks.md) · [Development](https://github.com/Lakehouse-Typescript/debezium/blob/main/docs/development.md)

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `debezium`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `debezium` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/debezium" --version
```
