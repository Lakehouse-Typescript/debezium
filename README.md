# Debezium for TypeScript

A TypeScript toolkit for database change data capture. It provides Debezium-compatible records, source connectors, Connect-style workers, an embedded Engine, and a Server that sends records to a sink.

## Quick start

Use Node.js 22.15 or later.

```sh
npm install debezium
```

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
  npx debezium-ts --config ./debezium.json
```

The runner writes records to `./debezium-events.ndjson` and saves progress in `./debezium-offset.json`. Configure custom paths in `debezium.json` or pass `--output` and `--checkpoint`.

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
- [Source connectors](https://github.com/Lakehouse-Typescript/debezium/blob/main/docs/source-connectors.md)
- [Checkpoints and schema history](https://github.com/Lakehouse-Typescript/debezium/blob/main/docs/storage.md)
- [Event formats and topic names](https://github.com/Lakehouse-Typescript/debezium/blob/main/docs/data-format-and-routing.md)
- [Record transformations](https://github.com/Lakehouse-Typescript/debezium/blob/main/docs/transformations.md)
- [Development](https://github.com/Lakehouse-Typescript/debezium/blob/main/docs/development.md)

## Package entry points

Import a connector or API from the package root or a focused subpath, such as `debezium/postgres`, `debezium/sqlite`, `debezium/engine`, `debezium/connect`, or `debezium/server`.

```ts
import { DebeziumEngine } from 'debezium/engine';
import { PostgresSourceConnector } from 'debezium/postgres';
```

## License

Apache-2.0
