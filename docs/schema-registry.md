# Schema Registry converters

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

The Avro, Protobuf, and JSON Schema converters can use
[Schema Registry Kafka](https://www.npmjs.com/package/schema-registry-kafka).
Start the registry with a Kafka broker available.

```sh
npx schema-registry-kafka --bootstrap-servers localhost:9092
```

For a TypeScript Debezium connector or KafkaJS adapter, configure the
converters with Kafka Connect property names.

```ts
import { createConnectConverterSet } from 'debezium/connect';

const converters = createConnectConverterSet({
  config: {
    'key.converter': 'io.confluent.connect.avro.AvroConverter',
    'key.converter.schema.registry.url': 'http://localhost:8081',
    'value.converter': 'io.confluent.connect.avro.AvroConverter',
    'value.converter.schema.registry.url': 'http://localhost:8081',
  },
});
```

For Protobuf, use `io.confluent.connect.protobuf.ProtobufConverter` for either
converter and set its matching `schema.registry.url` property. JSON Schema
uses `io.confluent.connect.json.JsonSchemaConverter`. The converters support
topic, record, and topic-record subject naming strategies.

For exact `NaN` and infinite floating-point values across Kafka Connect, select
Avro or Protobuf. JSON represents these values as strings. The standard Kafka
Connect JSON converter reads those strings as `0.0`. Compatible JSON consumers
can restore the values using the declared floating-point schema.

Use `basic.auth.user.info` or `bearer.auth.token` with the corresponding
converter prefix for authenticated registry access. The asynchronous
`fromConnectDataAsync` and `toConnectDataAsync` methods perform registry
requests. The KafkaJS adapters and Embedded Engine call them automatically.

For Debezium running in Java Kafka Connect, install the Confluent converter
plugins in the worker and use the same properties. See
[Debezium Avro serialization](https://debezium.io/documentation/reference/stable/configuration/avro.html)
and [Confluent converter configuration](https://docs.confluent.io/platform/current/schema-registry/connect.html).

## Share Avro change records

For an end-to-end example, run the [order history example](https://github.com/Lakehouse-Typescript/schema-registry-kafka/blob/main/docs/debezium.md).
It reads two revisions of an order, a delete and a Kafka tombstone through one
reader schema.

The converter carries the source precision and scale of Connect decimals.
It reads Avro decimals stored in either `bytes` or named `fixed` fields.
For PostgreSQL `NUMERIC(2,4)`, the Avro precision expands to four while the
Connect schema keeps the original two. A local Debezium timestamp retains
its millisecond, microsecond or nanosecond unit. Kafka Connect timestamps
use `timestamp-millis` for instants. MySQL `MicroTime` stays a signed integer
so durations can span several days.

A top-level `bytes` schema puts the bytes directly after the five-byte
Confluent header. An empty payload represents zero bytes and Kafka `null`
represents a tombstone. A byte field inside a record or a union uses Avro's
usual length prefix.

For a topic written by an earlier TypeScript converter with length-prefixed
top-level bytes, configure that topic's reader with
`value.converter.legacy.bytes.framing=true`. Use the matching `key.converter`
prefix for byte keys. For a standalone `AvroConverter`, set
`'legacy.bytes.framing': true` in `configure`. Keep one framing choice per
topic because both forms can start with the same bytes.
