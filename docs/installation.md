# Installation

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Use Node.js 22.15 or later. Install the package for SQLite, the embedded Engine,
record formats, and the Connect APIs.

```sh
npm install debezium
```

Install the client packages for each additional connector or sink. The package
loads each client when the corresponding integration is used.

## Source connectors

| Connector | Install alongside `debezium` |
| --- | --- |
| PostgreSQL | `pg pg-logical-replication` |
| MySQL and MariaDB | `mysql2 @vlasky/zongji` |
| CockroachDB | `pg` |
| MongoDB | `mongodb` |
| SQL Server | `mssql` |
| Oracle | `oracledb` |
| SQLite | Built-in client |

For TypeScript projects using PostgreSQL, SQL Server, or Oracle types, also
install the matching `@types/pg`, `@types/mssql`, or `@types/oracledb` package
as a development dependency.

## Sinks and storage

| Integration | Install alongside `debezium` |
| --- | --- |
| JDBC database sink | `pg`, `mysql2`, `mssql`, or `oracledb`, for the target database |
| MongoDB or Elasticsearch | `mongodb` or `@elastic/elasticsearch` |
| Redis offsets, history, or sink | `redis` |
| Amazon S3 | `@aws-sdk/client-s3` |
| Amazon Kinesis, SNS, or SQS | `@aws-sdk/client-kinesis`, `@aws-sdk/client-sns`, or `@aws-sdk/client-sqs` |
| Azure Blob history | `@azure/storage-blob` and `@azure/identity` for default credentials |
| Azure Event Hubs | `@azure/event-hubs` |
| Google Cloud Pub/Sub | `@google-cloud/pubsub` |
| NATS JetStream | `@nats-io/jetstream @nats-io/nats-core @nats-io/transport-node` |
| RabbitMQ or RabbitMQ Stream | `amqplib` or `rabbitmq-stream-js-client` |
| Qdrant or Infinispan | `@qdrant/js-client-grpc` or `infinispan` |
| Pulsar | `pulsar-client` |

Add `@aws-sdk/credential-providers` when using an AWS credentials profile.
Add `jks-js` when using a Java keystore for TLS configuration.

For example, install PostgreSQL capture with its TypeScript declarations using
the following commands.

```sh
npm install debezium pg pg-logical-replication
npm install --save-dev @types/pg
```
