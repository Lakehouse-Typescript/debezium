# Development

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

Set `DEBEZIUM_TEST_MYSQL_PORT` for a nondefault port. These tests create and
remove a uniquely named database, then verify snapshot, streaming, restart,
and partial-transaction replay behavior.
