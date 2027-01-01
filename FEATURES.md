# Debezium for TypeScript features

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Guide](GUIDE.md)

## Capture database changes

- Read PostgreSQL logical replication, MySQL and MariaDB binary logs, or SQLite trigger records.
- Capture changes from SQL Server, Oracle and CockroachDB using their database-specific connectors.

## Process records

- Represent source events as Debezium-compatible records.
- Apply transformations and route records to downstream destinations.

## Choose a runtime

- Embed the engine in an application or run connectors through a Connect-style worker.
- [Replicate a PostgreSQL or SQLite table into Iceberg](docs/sinks.md#iceberg) with keyed updates and replay protection.
- Configure a standalone server to deliver events to a sink and retain source offsets.

[Source connectors](README.md#source-connectors) · [Engine guide](docs/engine.md) · [Sink guide](docs/sinks.md)
