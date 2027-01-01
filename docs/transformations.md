# Record transformations

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Transformations let you change, filter, or route records as they move through a source worker, sink worker, Engine, or Server. The registry includes common Kafka Connect transformations and Debezium-specific transformations.

## Configure a transformation

List transformations in `transforms`, then set each one's type with `transforms.<name>.type`:

```properties
transforms=unwrap,route
transforms.unwrap.type=io.debezium.transforms.ExtractNewRecordState
transforms.route.type=org.apache.kafka.connect.transforms.RegexRouter
```

Transformations run in the order shown in the list. The `TransformationRegistry` lets an application register additional transformations by name.

## Choose which records are changed

Define predicates with `predicates` and `predicates.<name>.type`. Add `transforms.<name>.predicate` to a transformation to run it only when a predicate matches. Set `transforms.<name>.negate=true` to reverse the match.

Built-in predicates include `TopicNameMatches`, `HasHeaderKey`, `RecordIsTombstone`, and Debezium's `FieldValueMatches`.

## Included transformations

| Goal | Examples |
| --- | --- |
| Change values and keys | `Cast`, `ExtractField`, `Flatten`, `MaskField`, `ReplaceField`, `ValueToKey`, `InsertField` |
| Change headers and timestamps | `DropHeaders`, `HeaderFrom`, `InsertHeader`, `TimestampConverter`, `TimestampRouter` |
| Filter or route records | `Filter`, `RegexRouter`, event unwrapping, schema-change filtering, topic routing, and outbox routing |
| Convert database values | MongoDB document-state extraction, geometry conversion, vector conversion, TimescaleDB routing, and JDBC naming |
| Add observability | OpenTelemetry tracing and OpenLineage events |
| Control record size | Proportional truncation and S3 claim checks through `EnforceRecordSize` |

The package also includes transformations for Neo4j, MySQL snapshot records, and field-to-embedding conversion. See the [storage guide](storage.md) for S3 claim checks.

`ActivateTracingSpan` uses OpenTelemetry context from record headers and adds span details to records. Configure it with the Java-compatible `tracing.*` settings. `OpenLineage` can publish run events over HTTP or to the console. Set `openlineage.integration.enabled` and `openlineage.integration.config.file.path` to configure its transport and job details.

`TimezoneConverter` treats a timezone-free timestamp as local time in `converted.timezone` and changes it to the matching instant. Values with a time zone keep their instant and get the offset of the configured zone. `source.ts_ms`, `source.ts_us`, and `source.ts_ns` change only when `include.list` names them.

`EventRouter` can turn a JSON payload into a structured value with `table.expand.json.payload=true`.

## Scripting and custom extensions

`ContentBasedRouter` and Debezium's scripting `Filter` can evaluate Graal.js expressions. As in Graal.js, `int64` values are numbers in expressions. File-backed WebAssembly engines are available through `wasm.chicory` and `wasm.chicory-interpreter`. Register additional scripting engines, predicates, or transformation factories through `TransformationRegistry`.

Geometry transformations preserve the Connect schema while converting WKB and EWKB values or swapping coordinates. `SwapGeometryCoordinates` uses SRIDs `4326`, `3857`, and `4269` by default. `OpenLineage` can publish run events over HTTP or to the console.
