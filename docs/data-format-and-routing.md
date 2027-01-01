# Event formats and topic names

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Debezium records carry a key, a value, and optional headers. The value uses a Connect schema so consumers can understand each field and its type.

## Record operations and converters

Source records use the Debezium envelope with `read`, `create`, `update`, `delete`, `truncate`, or `message` operations. Transaction metadata can add `BEGIN` and `END` records with per-table event counts.

Converters are available from `debezium/connect` and the package root:

- String, byte-array, and simple-header converters.
- Schema-aware JSON with exact 64-bit integer and Decimal support.
- Avro, Protobuf, and JSON Schema converters for Confluent-compatible registries.
- CloudEvents JSON conversion.

Registry-backed converters support asynchronous conversion. The KafkaJS adapters and Embedded Engine use it automatically.

## Plain JSON

Use `schemasEnable: false` to exchange plain JSON and omit the Connect schema envelope.

```ts
import { JsonConverter } from 'debezium/connect';

const converter = new JsonConverter({ schemasEnable: false });
const bytes = converter.fromConnectData('inventory', null, { id: 42, name: 'tea' });
const { schema, value } = converter.toConnectData('inventory', bytes);
// schema is null and value is { id: 42n, name: 'tea' }
```

Plain JSON integers decode as `bigint` to preserve 64-bit IDs. `JsonConverter` and `parseConnectJson` validate UTF-8 before parsing. Malformed bytes raise `ConnectDataError`, so consumers can handle the original record with its key intact.

A `null` value with a `null` schema produces a Kafka tombstone. Consumers that need field types can use the default schema-enabled converter.

## Topic naming

Relational connectors and MongoDB support Debezium's default, schema, regex, and Unicode topic naming strategies. Regex strategies match the full topic name and support Java-style capture group replacements.

```ts
const routedPostgresConfig = {
  'topic.prefix': 'inventory',
  'topic.naming.strategy': 'io.debezium.schema.SchemaRegexTopicNamingStrategy',
  'topic.regex': '^inventory\\.public\\.(.*)$',
  'topic.replacement': 'inventory.$1',
};
```

Regex routing adds `__dbz__physicalTableIdentifier` to structured keys by default. This keeps records from different tables distinct when they share a topic. Set `topic.key.enforce.uniqueness=false` when source keys are already unique. Unicode strategies encode characters outside Kafka's ASCII topic alphabet as `_uXXXX`.

You can pass a built-in strategy directly to connector options or add a custom strategy with `TopicNamingStrategyRegistry`.

## Avro-compatible names

Set `schema.name.adjustment.mode` and `field.name.adjustment.mode` to `avro` or `avro_unicode` when a registry needs Avro-compatible names. Both settings default to `none`. The field setting uses `avro` automatically when a Confluent or Apicurio Avro converter is configured.

```ts
const avroConfig = {
  'field.name.adjustment.mode': 'avro',
  'schema.name.adjustment.mode': 'avro_unicode',
};
```
