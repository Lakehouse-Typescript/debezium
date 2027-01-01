# Kafka Connect-compatible worker

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Use the worker to run source and sink connectors as managed tasks. It provides a REST API for creating connectors and checking their status.

## Built-in connectors

`createBuiltInConnectorRegistry()` includes PostgreSQL, MySQL, MariaDB, SQLite, CockroachDB, MongoDB, Oracle, and SQL Server source connectors. It also includes JDBC, MongoDB, and Elasticsearch sinks. Register your own connector plugins alongside these built-ins.

The worker can manage several connectors at once. It regenerates task settings when a connector requests reconfiguration and keeps the connector's saved offsets.

At startup, source connectors list unrecognized options in a `DEBEZIUM_UNUSED_OPTIONS` warning. Check the listed names against the connector’s configuration guide.

## REST API

`ConnectRestApi` listens on `127.0.0.1:8083` by default. It provides Kafka Connect-style connector configuration, validation, status, task information, active topics, and worker information. A host application can provide a logger adapter to support logger administration routes.

Use `POST /connectors/{name}/restart?includeTasks=false` to restart a connector while its active tasks continue running. In a worker group, send the request to the worker listed by the connector's `worker_id`.

## Multiple workers

`KafkaJsConnectWorkerGroup` coordinates workers through Kafka. One worker owns each connector lifecycle, while the group assigns task IDs to workers. The group uses compacted Kafka topics to store connector configuration, target state, task configuration, task status, and active topics.

Use a shared source-offset store when tasks can move between workers. Each task then resumes from its last committed offset after reassignment.

## Offset storage

The worker uses Kafka offset storage by default. Set `bootstrap.servers` and the `offset.storage.*` properties in the worker configuration. Kafka Connect topic-creation settings are also supported.

Other built-in choices include:

- Kafka Connect's file store with `offset.storage.file.filename`.
- Kafka Connect's in-memory store.
- Debezium's Redis offset store.
- A custom store supplied through `createSourceOffsetStore`.

`KafkaJsSourceOffsetStore` saves connector offsets in a compacted Kafka topic.

## Configuration providers

Providers let connector settings read values from files or environment variables. The built-in providers are `FileConfigProvider`, `DirectoryConfigProvider`, and `EnvVarConfigProvider`.

```ts
import {
  ConfigProviderClassName,
  ConnectWorker,
  createBuiltInConnectorRegistry,
} from 'debezium';

const worker = new ConnectWorker({
  registry: createBuiltInConnectorRegistry(),
  workerConfig: {
    'config.providers': 'file,env',
    'config.providers.file.class': ConfigProviderClassName.file,
    'config.providers.file.param.allowed.paths': '/etc/debezium',
    'config.providers.env.class': ConfigProviderClassName.env,
    'config.providers.env.param.allowlist.pattern': '^DEBEZIUM_.*',
  },
});
```

Reference provider values in connector settings with expressions such as `${file:/etc/debezium/credentials.properties:database.password}` or `${env:DEBEZIUM_DATABASE_PASSWORD}`. Providers can set a time-to-live for values. Set `config.action.reload=restart` to restart a connector when that time expires.

## Error handling and transformations

Source and sink workers support Kafka Connect's transformation error settings, including retries, error tolerance, logs, and dead-letter queues. Supply an error reporter to connect these reports to your logging and Kafka setup. The settings also cover errors in key, value, and header converters.

Before its consumer group commits offsets, a sink connector starts at the beginning of its topics, as in Kafka Connect. Set `fromBeginning: false` on the record source to start with new records only.

See the [transformation guide](transformations.md) for transformation and predicate configuration.
