# Development

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Use Node.js 22.15 or later.

## Build and test

```sh
npm install
npm run typecheck
npm test
npm run build
```

The package outputs ESM and TypeScript declarations under `dist/`.

The SQLite integration tests run locally. To include PostgreSQL integration tests, point the test suite at a database with logical replication enabled and a user allowed to create schemas, publications, and replication slots.

```sh
DEBEZIUM_TEST_POSTGRES_HOST=localhost \
DEBEZIUM_TEST_POSTGRES_DATABASE=postgres \
DEBEZIUM_TEST_POSTGRES_USER=postgres \
npm test
```

Set `DEBEZIUM_TEST_POSTGRES_PORT` and `DEBEZIUM_TEST_POSTGRES_PASSWORD` when needed. The tests create uniquely named objects and remove them after capture.

To include MySQL integration tests, use a server with `log_bin` enabled,
`binlog_format=ROW`, and `binlog_row_image=FULL`. The test user needs permission
to create and drop databases, read the binlog, and acquire the initial snapshot
lock.

```sh
DEBEZIUM_TEST_MYSQL_HOST=localhost \
DEBEZIUM_TEST_MYSQL_USER=debezium \
DEBEZIUM_TEST_MYSQL_PASSWORD=replace-me \
npm test
```

Set `DEBEZIUM_TEST_MYSQL_PORT` for a nondefault port. The tests create and
remove uniquely named databases. They cover snapshots, streaming, restarts,
table changes, incremental snapshots, value types, and transactions that were
only partly delivered. Run them once with `binlog_row_metadata=FULL` and once
with `MINIMAL`, because the connector reads table definitions differently.

Set `DEBEZIUM_TEST_MONGODB_URI` to a replica set to include the MongoDB test.

The continuous integration workflow runs the PostgreSQL and MySQL tests
against PostgreSQL 14 and 18 and MySQL 8.0 and 8.4. The SQL Server, Oracle,
CockroachDB, MariaDB, and Elasticsearch tests use stand-ins for the server, so
try changes to those connectors against a real one.

`npm run test:clean-install` packs the package, installs it with just the required
dependencies in a temporary folder, and checks its imports and type declarations.
