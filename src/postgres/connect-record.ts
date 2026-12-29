import { Schema, SchemaBuilder, Struct } from '../connect/data.js';
import { Circle, Geography, Geometry, Line, Point } from '../connect/geometry.js';
import { Envelope } from '../connect/envelope.js';
import { SourceRecord, type RecordHeader } from '../connect/record.js';
import { markUnavailableColumn } from '../connect/unavailable-column.js';
import { transactionBlockSchema, transactionSchemas } from '../connect/transaction.js';
import type {
  ChangeRecord,
  ChangeRecordColumnMetadata,
  ChangeRecordLogicalType,
  JsonObject,
  PreciseDecimal,
  SchemaChangeEnvelope,
} from '../core/types.js';
import type { NormalizedPostgresConnectorOptions } from './config.js';
import { temporalPrecision } from './type-modifiers.js';
import {
  getChangeRecordDataCollectionId,
  getChangeRecordSchemaMetadata,
  getPostgresSnapshotMarker,
} from './record-schema-metadata.js';
import { DEBEZIUM_VERSION } from '../core/version.js';
import { decimalSchema, variableScaleDecimalSchema } from '../connect/decimal.js';
import { copyUnchangedToastColumns, isUnchangedToastColumn } from './pgoutput.js';
import { unavailableConnectValue, zeroConnectValue } from './placeholder-values.js';
import { SchemaChangeRecordBuilder } from '../connect/schema-change.js';
import { ColumnMappers } from '../relational/column-mappers.js';
import { CustomConverterRegistry } from '../relational/custom-converters.js';
import {
  buildRelationalFieldSchema,
  resolveRelationalConversion,
  type RelationalConversion,
} from '../relational/record-conversion.js';
import { temporalConversion, type TemporalConversion } from '../relational/temporal-precision.js';
import type { RelationalColumnMetadata } from '../relational/column-metadata.js';
import { augmentSourceRecordKey, dataCollectionId } from '../relational/topic-naming-strategy.js';

interface TableSchemas {
  readonly beforeRow: Schema;
  readonly afterRow: Schema;
  readonly envelope: Schema;
  readonly columns: readonly ColumnPlan[];
}

/** A column with its conversion already resolved. */
interface ColumnPlan {
  readonly metadata: ChangeRecordColumnMetadata;
  readonly relational: RelationalColumnMetadata;
  readonly convert: RelationalConversion;
  readonly temporal: TemporalConversion | null;
}

const MAX_SCHEMA_VARIANTS = 256;

const SPARSE_VECTOR_SCHEMA_NAME = 'io.debezium.data.SparseDoubleVector';
const optionalLong = Schema.primitive('int64', { optional: true });
const optionalString = Schema.primitive('string', { optional: true });
const sourceSchema = Schema.struct([
  { name: 'version', schema: Schema.STRING_SCHEMA },
  { name: 'connector', schema: Schema.STRING_SCHEMA },
  { name: 'name', schema: Schema.STRING_SCHEMA },
  { name: 'ts_ms', schema: Schema.INT64_SCHEMA },
  { name: 'snapshot', schema: snapshotSchema() },
  { name: 'db', schema: Schema.STRING_SCHEMA },
  { name: 'sequence', schema: optionalString },
  { name: 'ts_us', schema: optionalLong },
  { name: 'ts_ns', schema: optionalLong },
  { name: 'schema', schema: Schema.STRING_SCHEMA },
  { name: 'table', schema: Schema.STRING_SCHEMA },
  { name: 'txId', schema: optionalLong },
  { name: 'lsn', schema: optionalLong },
  { name: 'xmin', schema: optionalLong },
  { name: 'origin', schema: optionalString },
  { name: 'origin_lsn', schema: optionalLong },
], { name: 'io.debezium.connector.postgresql.Source', version: 1 });
const transactionSchemaSet = transactionSchemas();
const messageKeySchema = Schema.struct([
  { name: 'prefix', schema: optionalString },
], { name: 'io.debezium.connector.postgresql.MessageKey', version: 1 });
const messageBlockSchema = Schema.struct([
  { name: 'prefix', schema: optionalString },
  { name: 'content', schema: Schema.primitive('bytes', { optional: true }) },
], { name: 'io.debezium.connector.postgresql.Message', version: 1 });
const messageValueSchema = Schema.struct([
  { name: 'op', schema: Schema.STRING_SCHEMA },
  { name: 'ts_ms', schema: optionalLong },
  { name: 'source', schema: sourceSchema },
  { name: 'transaction', schema: transactionBlockSchema() },
  { name: 'message', schema: messageBlockSchema },
], { name: 'io.debezium.connector.postgresql.MessageValue', version: 1 });
const heartbeatKeySchema = Schema.struct([
  { name: 'serverName', schema: Schema.STRING_SCHEMA },
], { name: 'io.debezium.connector.common.ServerNameKey', version: 1 });
const heartbeatValueSchema = Schema.struct([
  { name: 'ts_ms', schema: Schema.INT64_SCHEMA },
], { name: 'io.debezium.connector.common.Heartbeat', version: 1 });
const arrayElementTypes = new Map<number, number>([
  [1000, 16], [1001, 17], [1002, 18], [1003, 19], [1005, 21], [1007, 23], [1008, 18], [1009, 25],
  [1014, 1042], [1015, 1043], [1016, 20], [1017, 600], [1018, 601], [1019, 602], [1020, 603],
  [1021, 700], [1022, 701], [1027, 604], [1028, 26], [1040, 829], [1041, 869], [629, 628], [719, 718], [651, 650], [775, 774],
  [1115, 1114], [1182, 1082], [1183, 1083], [1185, 1184], [1187, 1186], [1231, 1700],
  [1270, 1266], [1561, 1560], [1563, 1562], [199, 114], [2951, 2950], [3807, 3802], [3905, 3904], [3907, 3906], [3909, 3908],
  [3911, 3910], [3913, 3912], [3927, 3926],
]);

export class PostgresConnectRecordBuilder {
  private readonly tableSchemas = new WeakMap<object, Map<string, TableSchemas>>();
  private readonly inferredSchemas = new Map<string, { readonly fingerprint: string; readonly schemas: TableSchemas }>();
  private readonly keySchemas = new WeakMap<object, Map<string, KeySchema>>();
  private readonly schemaChangeBuilder: SchemaChangeRecordBuilder;

  constructor(
    private readonly options: NormalizedPostgresConnectorOptions,
    private readonly customConverters = new CustomConverterRegistry(),
    private readonly columnMappers = new ColumnMappers(),
  ) {
    this.schemaChangeBuilder = new SchemaChangeRecordBuilder('postgresql', sourceSchema);
  }

  build(
    record: ChangeRecord,
    sourceOffset: Readonly<Record<string, unknown>>,
    timestamp: number | null,
    headers: readonly RecordHeader[],
  ): SourceRecord {
    const value = record.value;
    if (value === null) {
      const collection = getChangeRecordDataCollectionId(record) ??
        fallbackPostgresCollectionId(
          postgresCollectionFromTopic(record.topic, this.options.topicPrefix),
          this.options.connection.database,
        );
      const key = this.buildKey(
        record.topic,
        record.key,
        getChangeRecordSchemaMetadata(record)?.keyFields ?? [],
        postgresCollectionFromTopic(record.topic, this.options.topicPrefix),
      );
      return augmentSourceRecordKey(new SourceRecord({
        sourcePartition: { server: this.options.topicPrefix },
        sourceOffset,
        topic: record.topic,
        keySchema: key?.schema ?? null,
        key: key?.value ?? null,
        valueSchema: null,
        value: null,
        timestamp,
        headers,
      }), this.options.topicNamingStrategy, collection);
    }

    if (isRecord(value) && isRecord(value.message)) {
      return this.buildLogicalMessage(record, value, sourceOffset, timestamp, headers);
    }
    if (isRecord(value) && (value.status === 'BEGIN' || value.status === 'END')) {
      return this.buildTransactionMetadata(record, value, sourceOffset, timestamp, headers);
    }
    if (isRecord(value) && Object.keys(value).length === 1 && Object.hasOwn(value, 'ts_ms')) {
      return this.buildHeartbeat(record, value, sourceOffset, timestamp, headers);
    }
    if (isSchemaChangeEnvelope(value)) {
      return this.schemaChangeBuilder.create({
        topicPrefix: this.options.topicPrefix,
        sourcePartition: { server: this.options.topicPrefix },
        sourceOffset,
        source: makeSourceStruct(value.source as unknown as JsonObject),
        databaseName: value.databaseName,
        schemaName: value.schemaName ?? null,
        ddl: value.ddl ?? null,
        tableChanges: value.tableChanges,
        timestamp: timestamp ?? value.ts_ms,
        headers,
      });
    }
    return this.buildDataChange(record, sourceOffset, timestamp, headers);
  }

  private buildDataChange(
    record: ChangeRecord,
    sourceOffset: Readonly<Record<string, unknown>>,
    timestamp: number | null,
    headers: readonly RecordHeader[],
  ): SourceRecord {
    const value = record.value;
    if (!isRecord(value)) throw new TypeError('PostgreSQL change event value must be an object');
    const metadata = getChangeRecordSchemaMetadata(record);
    const before = isRecord(value.before) ? value.before : null;
    const after = isRecord(value.after) ? value.after : null;
    const sourceMetadata = isRecord(value.source) ? value.source : {};
    const dataCollection = typeof sourceMetadata.schema === 'string' && typeof sourceMetadata.table === 'string'
      ? `${sourceMetadata.schema}.${sourceMetadata.table}`
      : postgresCollectionFromTopic(record.topic, this.options.topicPrefix);
    const collection = getChangeRecordDataCollectionId(record) ??
      (typeof sourceMetadata.schema === 'string' && typeof sourceMetadata.table === 'string'
        ? dataCollectionId({
          identifier: dataCollection,
          catalog: this.options.connection.database,
          schema: sourceMetadata.schema,
          table: sourceMetadata.table,
        })
        : fallbackPostgresCollectionId(dataCollection, this.options.connection.database));
    const tableSchemas = this.getTableSchemas(
      record.topic,
      dataCollection,
      metadata?.valueFields ?? [],
      [before, after],
    );
    const key = this.buildKey(record.topic, record.key, metadata?.keyFields ?? [], dataCollection);
    const source = makeSourceStruct(isRecord(value.source) ? value.source : {}, getPostgresSnapshotMarker(record));
    const envelope = new Struct(tableSchemas.envelope)
      .put('before', before === null
        ? null
        : makeStruct(tableSchemas.beforeRow, before, tableSchemas.columns, this.options))
      .put('after', after === null
        ? null
        : makeStruct(tableSchemas.afterRow, after, tableSchemas.columns, this.options))
      .put('op', typeof value.op === 'string' ? value.op : 'u')
      .put('source', source)
      .put('transaction', makeTransactionBlock(value.transaction))
      .put('ts_ms', asOptionalInt64(value.ts_ms))
      .put('ts_us', asOptionalInt64(value.ts_us))
      .put('ts_ns', asOptionalInt64(value.ts_ns))
      .validate();

    return augmentSourceRecordKey(new SourceRecord({
      sourcePartition: { server: this.options.topicPrefix },
      sourceOffset,
      topic: record.topic,
      keySchema: key?.schema ?? null,
      key: key?.value ?? null,
      valueSchema: tableSchemas.envelope,
      value: envelope,
      timestamp,
      headers,
    }), this.options.topicNamingStrategy, collection);
  }

  private buildLogicalMessage(
    record: ChangeRecord,
    value: JsonObject,
    sourceOffset: Readonly<Record<string, unknown>>,
    timestamp: number | null,
    headers: readonly RecordHeader[],
  ): SourceRecord {
    const message = value.message;
    if (!isRecord(message)) throw new TypeError('PostgreSQL logical message must contain a message object');
    const source = makeSourceStruct(isRecord(value.source) ? value.source : {});
    const content = typeof message.content === 'string'
      ? Buffer.from(message.content, 'base64')
      : message.content instanceof Uint8Array ? message.content : null;
    const messageBlock = new Struct(messageBlockSchema)
      .put('prefix', nullableString(message.prefix))
      .put('content', content);
    const messageValue = new Struct(messageValueSchema)
      .put('op', typeof value.op === 'string' ? value.op : 'm')
      .put('ts_ms', asOptionalInt64(value.ts_ms))
      .put('source', source)
      .put('transaction', makeTransactionBlock(value.transaction))
      .put('message', messageBlock);
    const keyObject = record.key ?? {};
    const key = new Struct(messageKeySchema).put('prefix', nullableString(keyObject.prefix));

    return new SourceRecord({
      sourcePartition: { server: this.options.topicPrefix },
      sourceOffset,
      topic: record.topic,
      keySchema: messageKeySchema,
      key,
      valueSchema: messageValueSchema,
      value: messageValue,
      timestamp,
      headers,
    });
  }

  private buildTransactionMetadata(
    record: ChangeRecord,
    value: JsonObject,
    sourceOffset: Readonly<Record<string, unknown>>,
    timestamp: number | null,
    headers: readonly RecordHeader[],
  ): SourceRecord {
    const keyObject = record.key ?? {};
    const key = new Struct(transactionSchemaSet.key).put('id', stringValue(keyObject.id));
    const collections = Array.isArray(value.data_collections)
      ? value.data_collections.map((entry) => {
        const collection = isRecord(entry) ? entry : {};
        return new Struct(transactionSchemaSet.eventCountPerDataCollection)
          .put('data_collection', stringValue(collection.data_collection))
          .put('event_count', asInt64(collection.event_count));
      })
      : null;
    const transactionValue = new Struct(transactionSchemaSet.value)
      .put('status', stringValue(value.status))
      .put('id', stringValue(value.id))
      .put('event_count', asOptionalInt64(value.event_count))
      .put('data_collections', collections)
      .put('ts_ms', asInt64(value.ts_ms));

    return new SourceRecord({
      sourcePartition: { server: this.options.topicPrefix },
      sourceOffset,
      topic: record.topic,
      keySchema: transactionSchemaSet.key,
      key,
      valueSchema: transactionSchemaSet.value,
      value: transactionValue,
      timestamp,
      headers,
    });
  }

  private buildHeartbeat(
    record: ChangeRecord,
    value: JsonObject,
    sourceOffset: Readonly<Record<string, unknown>>,
    timestamp: number | null,
    headers: readonly RecordHeader[],
  ): SourceRecord {
    const keyObject = record.key ?? {};
    const key = new Struct(heartbeatKeySchema)
      .put('serverName', stringValue(keyObject.serverName ?? this.options.topicPrefix));
    const heartbeatValue = new Struct(heartbeatValueSchema).put('ts_ms', asInt64(value.ts_ms));
    return new SourceRecord({
      sourcePartition: { server: this.options.topicPrefix },
      sourceOffset,
      topic: record.topic,
      keySchema: heartbeatKeySchema,
      key,
      valueSchema: heartbeatValueSchema,
      value: heartbeatValue,
      timestamp,
      headers,
    });
  }

  private buildKey(
    topic: string,
    value: JsonObject | null,
    metadataFields: readonly ChangeRecordColumnMetadata[],
    dataCollection: string,
  ): { readonly schema: Schema; readonly value: Struct } | null {
    if (value === null) return null;
    const fields = metadataFields.length === 0
      ? Object.keys(value).map((name) => ({ name, nativeType: -1, nativeTypeModifier: -1 }))
      : metadataFields;
    const { schema, columns } = this.getKeySchema(topic, value, fields, metadataFields.length > 0, dataCollection);
    return { schema, value: makeStruct(schema, value, columns, this.options) };
  }

  private getKeySchema(
    topic: string,
    value: JsonObject,
    fields: readonly ChangeRecordColumnMetadata[],
    cacheable: boolean,
    dataCollection: string,
  ): KeySchema {
    // Unique indexes that treat nulls as equal can put a null into the key.
    const nullable = fields.filter((field) => value[field.name] === null || value[field.name] === undefined);
    const variant = JSON.stringify([topic, arrayDepths(fields, value), nullable.map((field) => field.name)]);
    const cache = cacheable ? variantsOf(this.keySchemas, fields) : undefined;
    const cached = cache?.get(variant);
    if (cached !== undefined) return cached;
    const schema = Schema.struct(fields.map((field) => ({
      name: field.name,
      schema: this.buildFieldSchema(field, dataCollection, nullable.includes(field), [value[field.name]]),
    })), { name: topic + '.Key' });
    const result = Object.freeze({ schema, columns: this.planColumns(fields, dataCollection) });
    cache?.set(variant, result);
    return result;
  }

  private getTableSchemas(
    topic: string,
    dataCollection: string,
    valueFields: readonly ChangeRecordColumnMetadata[],
    samples: readonly [JsonObject | null, JsonObject | null],
  ): TableSchemas {
    const columns = valueFields.length === 0 ? inferFields(samples) : valueFields;
    const beforeSample = samples[0] ?? samples[1];
    const afterSample = samples[1] ?? samples[0];
    const beforeDepths = arrayDepths(columns, beforeSample);
    const afterDepths = beforeSample === afterSample ? beforeDepths : arrayDepths(columns, afterSample);
    const nullable = columns.filter((column) => column.optional === false &&
      samples.some((row) => row !== null && hasNoValue(column, row, this.options))).map((column) => column.name);
    const variant = [topic, beforeDepths, afterDepths, ...nullable].join('\u0000');

    if (valueFields.length === 0) {
      const fingerprint = JSON.stringify([variant, columns.map((column) => column.name),
        columns.map((column) => inferSchema(valuesFor(column.name, samples), true).type)]);
      const cached = this.inferredSchemas.get(topic);
      if (cached?.fingerprint === fingerprint) return cached.schemas;
      const schemas = this.buildTableSchemas(topic, dataCollection, columns, nullable, beforeSample, afterSample, false);
      this.inferredSchemas.set(topic, { fingerprint, schemas });
      return schemas;
    }

    const variants = variantsOf(this.tableSchemas, valueFields);
    let schemas = variants.get(variant);
    if (schemas === undefined) {
      schemas = this.buildTableSchemas(
        topic, dataCollection, columns, nullable, beforeSample, afterSample, beforeDepths === afterDepths,
      );
      variants.set(variant, schemas);
    }
    return schemas;
  }

  private buildTableSchemas(
    topic: string,
    dataCollection: string,
    columns: readonly ChangeRecordColumnMetadata[],
    nullable: readonly string[],
    beforeSample: JsonObject | null,
    afterSample: JsonObject | null,
    sameRow: boolean,
  ): TableSchemas {
    const makeRow = (sample: JsonObject | null): Schema => Schema.struct(columns.map((column) => ({
      name: column.name,
      schema: this.buildFieldSchema(
        column,
        dataCollection,
        (column.optional ?? true) || nullable.includes(column.name),
        valuesFor(column.name, [sample]),
      ),
    })), { name: topic + '.Value', optional: true });
    const beforeRow = makeRow(beforeSample);
    const afterRow = sameRow || beforeSample === afterSample ? beforeRow : makeRow(afterSample);
    const envelope = Envelope.defineSchema()
      .withName(Envelope.schemaName(topic))
      .withSchema(beforeRow, 'before')
      .withSchema(afterRow, 'after')
      .withSource(sourceSchema)
      .withTransaction(transactionBlockSchema())
      .build()
      .schema;
    return Object.freeze({ beforeRow, afterRow, envelope, columns: this.planColumns(columns, dataCollection) });
  }

  private buildFieldSchema(
    column: ChangeRecordColumnMetadata,
    dataCollection: string,
    optional: boolean,
    samples: readonly unknown[],
  ): Schema {
    let schema = postgresColumnSchema(column, optional, samples, this.options);
    if (column.hasDefaultValue === true && !optional) {
      const defaultValue = toConnectValue(schema, column.defaultValue, column, this.options);
      if (defaultValue !== null) schema = SchemaBuilder.from(schema).defaultValue(defaultValue).build();
    }
    schema = temporalConversion(schema, this.options.timePrecisionMode)?.schema ?? schema;
    return buildRelationalFieldSchema(
      postgresColumnMetadata(column, dataCollection, optional),
      schema,
      this.customConverters,
      this.columnMappers,
    );
  }

  private planColumns(columns: readonly ChangeRecordColumnMetadata[], dataCollection: string): readonly ColumnPlan[] {
    return columns.map((metadata) => {
      const relational = postgresColumnMetadata(metadata, dataCollection);
      return {
        metadata,
        relational,
        convert: resolveRelationalConversion(relational, this.customConverters, this.columnMappers),
        temporal: temporalConversion(postgresColumnSchema(metadata, true, [], this.options), this.options.timePrecisionMode),
      };
    });
  }
}

interface KeySchema {
  readonly schema: Schema;
  readonly columns: readonly ColumnPlan[];
}

/** Schemas of one table differ only in array depth and in required columns that turn out to hold no value. */
function variantsOf<T>(cache: WeakMap<object, Map<string, T>>, owner: object): Map<string, T> {
  let variants = cache.get(owner);
  if (variants === undefined) {
    variants = new Map();
    cache.set(owner, variants);
  } else if (variants.size > MAX_SCHEMA_VARIANTS) {
    variants.clear();
  }
  return variants;
}

function arrayDepths(columns: readonly ChangeRecordColumnMetadata[], row: JsonObject | null): string {
  let depths = '';
  for (const column of columns) {
    if (column.arrayElementType === undefined && !arrayElementTypes.has(column.baseType ?? column.nativeType)) continue;
    depths += `${row === null ? 1 : arrayDimensions([row[column.name]])},`;
  }
  return depths;
}

/**
 * Whether a column the catalog declares NOT NULL holds nothing that can be sent. The WAL may predate the constraint,
 * and some values have no Connect form: NaN in a precise decimal, or an unchanged TOAST value without a placeholder.
 */
function hasNoValue(
  column: ChangeRecordColumnMetadata,
  row: JsonObject,
  options: NormalizedPostgresConnectorOptions,
): boolean {
  if (!Object.hasOwn(row, column.name)) return false;
  const value = row[column.name];
  if (value === null || value === undefined) return true;
  if (typeof value !== 'string' && !(value instanceof Uint8Array)) return false;
  if (isSpecialNumber(value)) return isPreciseNumeric(column, options);
  return isUnchangedToastColumn(row, column.name) &&
    unavailableConnectValue(postgresColumnSchema(column, true, [], options), options.unavailableValuePlaceholder) === null;
}

function isPreciseNumeric(column: ChangeRecordColumnMetadata, options: NormalizedPostgresConnectorOptions): boolean {
  return options.decimalHandlingMode === 'precise' && column.arrayElementType === undefined &&
    (column.baseType ?? column.nativeType) === 1700;
}

function isSpecialNumber(value: unknown): value is string {
  return value === 'NaN' || value === 'Infinity' || value === '-Infinity';
}

function isSchemaChangeEnvelope(value: unknown): value is SchemaChangeEnvelope {
  return isRecord(value) && isRecord(value.source) &&
    typeof value.ts_ms === 'number' && Number.isSafeInteger(value.ts_ms) &&
    (typeof value.databaseName === 'string' || value.databaseName === null) &&
    Array.isArray(value.tableChanges) && value.tableChanges.every((entry) =>
      isRecord(entry) && typeof entry.type === 'string' && typeof entry.database === 'string' &&
      typeof entry.name === 'string' && (typeof entry.id === 'string' || entry.id === undefined) &&
      (isRecord(entry.table) || entry.table === null));
}

function snapshotSchema(): Schema {
  return Schema.primitive('string', {
    name: 'io.debezium.data.Enum',
    version: 1,
    optional: true,
    defaultValue: 'false',
    parameters: { allowed: 'true,first,first_in_data_collection,last_in_data_collection,last,false,incremental' },
  });
}

function makeSourceStruct(source: JsonObject, snapshotMarker?: string): Struct {
  return new Struct(sourceSchema)
    .put('version', stringValue(source.version ?? DEBEZIUM_VERSION))
    .put('connector', stringValue(source.connector ?? 'postgresql'))
    .put('name', stringValue(source.name))
    .put('ts_ms', asInt64(source.ts_ms))
    .put('snapshot', snapshotMarker ?? (source.snapshot === 'incremental'
      ? 'incremental'
      : source.snapshot === true ? 'true' : source.snapshot === false ? 'false' : null))
    .put('db', stringValue(source.db))
    .put('sequence', nullableString(source.sequence))
    .put('ts_us', asOptionalInt64(source.ts_us))
    .put('ts_ns', asOptionalInt64(source.ts_ns))
    .put('schema', stringValue(source.schema))
    .put('table', stringValue(source.table))
    .put('txId', asOptionalInt64(source.txId))
    .put('lsn', asOptionalInt64(source.lsn))
    .put('xmin', asOptionalInt64(source.xmin))
    .put('origin', nullableString(source.origin))
    .put('origin_lsn', asOptionalInt64(source.origin_lsn))
    .validate();
}

function makeTransactionBlock(value: unknown): Struct | null {
  if (!isRecord(value)) return null;
  return new Struct(transactionBlockSchema())
    .put('id', stringValue(value.id))
    .put('total_order', asInt64(value.total_order))
    .put('data_collection_order', asInt64(value.data_collection_order));
}

function makeStruct(
  schema: Schema,
  row: JsonObject,
  columns: readonly ColumnPlan[],
  options: NormalizedPostgresConnectorOptions,
): Struct {
  const result = new Struct(schema);
  for (let index = 0; index < columns.length; index++) {
    const { metadata, convert, temporal } = columns[index]!;
    const field = schema.fields[index]!;
    const present = Object.hasOwn(row, field.name);
    if (!present) markUnavailableColumn(result, field.name);
    let value = convert(present ? row[field.name] : null, field.schema, (input, outputSchema) =>
      isUnchangedToastColumn(row, field.name)
        ? unavailableConnectValue(outputSchema, options.unavailableValuePlaceholder, metadata.logicalType === 'hstore')
        : temporal === null ? toConnectValue(outputSchema, input, metadata, options) : temporal.convert(input, !field.schema.optional));
    if (value === null && !present && !field.schema.optional) {
      // Without REPLICA IDENTITY FULL, PostgreSQL sends only the key of a deleted row.
      value = field.schema.hasDefaultValue ? field.schema.defaultValue : zeroConnectValue(field.schema);
    }
    result.put(field.name, value);
  }
  // Sinks can distinguish an omitted TOAST value from a literal placeholder.
  copyUnchangedToastColumns(row, result);
  return result;
}

function postgresColumnSchema(
  column: ChangeRecordColumnMetadata,
  optionalField: boolean,
  samples: readonly unknown[],
  options: NormalizedPostgresConnectorOptions,
): Schema {
  const nativeType = column.baseType ?? column.nativeType;
  const nativeTypeModifier = column.baseTypeModifier ?? column.nativeTypeModifier;
  const opts = { optional: optionalField };
  const arrayElementType = column.arrayElementType ?? arrayElementTypes.get(nativeType);
  if (arrayElementType !== undefined) {
    const elementColumn: ChangeRecordColumnMetadata = {
      name: column.name,
      nativeType: arrayElementType,
      nativeTypeModifier,
      ...(column.logicalType === undefined ? {} : { logicalType: column.logicalType }),
      ...(column.enumValues === undefined ? {} : { enumValues: column.enumValues }),
    };
    const arraySamples = samples.flatMap((sample) => Array.isArray(sample) ? sample : []);
    let schema = postgresColumnSchema(elementColumn, true, arraySamples, options);
    for (let dimension = 0; dimension < arrayDimensions(samples); dimension++) {
      schema = Schema.array(schema, { optional: optionalField || dimension > 0 });
    }
    return schema;
  }
  if (column.logicalType !== undefined) return logicalColumnSchema(column, column.logicalType, optionalField, options);
  switch (nativeType) {
    case 16: return Schema.primitive('boolean', opts);
    case 17: return Schema.primitive(options.binaryHandlingMode === 'bytes' ? 'bytes' : 'string', opts);
    case 20:
    case 26:
    case 5069: return Schema.primitive('int64', opts);
    case 21: return Schema.primitive('int16', opts);
    case 23: return Schema.primitive('int32', opts);
    case 700: return Schema.primitive('float32', opts);
    case 701: return Schema.primitive('float64', opts);
    case 790: return decimalColumnSchema(options.decimalHandlingMode, options.moneyFractionDigits, optionalField);
    case 1700: return numericColumnSchema(nativeTypeModifier, options.decimalHandlingMode, optionalField);
    case 25:
    case 1042:
    case 1043:
    case 18:
    case 19:
    case 27:
    case 28:
    case 29:
    case 3220:
    case 650:
    case 651:
    case 774:
    case 829:
    case 869:
    case 114:
    case 142:
    case 194:
    case 1048:
    case 2950:
    case 2970:
    case 3614:
    case 3615:
    case 3802:
    case 4072:
    case 5038:
    case 5039:
      return Schema.primitive('string', {
        ...opts,
        ...((nativeType === 114 || nativeType === 3802) ? { name: 'io.debezium.data.Json', version: 1 } : {}),
        ...(nativeType === 2950 ? { name: 'io.debezium.data.Uuid', version: 1 } : {}),
        ...(nativeType === 142 ? { name: 'io.debezium.data.Xml', version: 1 } : {}),
        ...(nativeType === 3614 ? { name: 'io.debezium.data.Tsvector', version: 1 } : {}),
      });
    case 600: return Point.schema(optionalField);
    case 601:
    case 602:
    case 603:
    case 604: return Geometry.schema().withOptional(optionalField);
    case 628: return Line.schema().withOptional(optionalField);
    case 718: return Circle.schema().withOptional(optionalField);
    case 1082:
      return Schema.primitive('int32', { name: 'io.debezium.time.Date', optional: optionalField, version: 1 });
    case 1083:
      return Schema.primitive(temporalPrecision(nativeTypeModifier) > 3 ? 'int64' : 'int32', {
        name: temporalPrecision(nativeTypeModifier) > 3 ? 'io.debezium.time.MicroTime' : 'io.debezium.time.Time',
        optional: optionalField,
        version: 1,
      });
    case 1114:
      return Schema.primitive('int64', {
        name: temporalPrecision(nativeTypeModifier) > 3 ? 'io.debezium.time.MicroTimestamp' : 'io.debezium.time.Timestamp',
        optional: optionalField,
        version: 1,
      });
    case 1184:
      return Schema.primitive('string', { name: 'io.debezium.time.ZonedTimestamp', optional: optionalField, version: 1 });
    case 1186:
      return options.intervalHandlingMode === 'string'
        ? Schema.primitive('string', { name: 'io.debezium.time.Interval', optional: optionalField, version: 1 })
        : Schema.primitive('int64', { name: 'io.debezium.time.MicroDuration', optional: optionalField, version: 1 });
    case 1266:
      return Schema.primitive('string', { name: 'io.debezium.time.ZonedTime', optional: optionalField, version: 1 });
    case 1560:
      if (nativeTypeModifier === 1 ||
        (nativeTypeModifier < 0 && samples.some((sample) => typeof sample === 'boolean'))) {
        return Schema.primitive('boolean', opts);
      }
      return Schema.primitive('bytes', {
        ...opts,
        name: 'io.debezium.data.Bits',
        version: 1,
        ...(nativeTypeModifier > 0 ? { parameters: { length: String(nativeTypeModifier) } } : {}),
      });
    case 1562:
      return Schema.primitive('bytes', {
        ...opts,
        name: 'io.debezium.data.Bits',
        version: 1,
        parameters: { length: String(nativeTypeModifier < 0 ? 2_147_483_647 : nativeTypeModifier) },
      });
    case 3904:
    case 3906:
    case 3908:
    case 3910:
    case 3912:
    case 3926:
      return Schema.primitive('string', opts);
    default:
      return inferSchema(samples, optionalField);
  }
}

function logicalColumnSchema(
  column: ChangeRecordColumnMetadata,
  logicalType: ChangeRecordLogicalType,
  optional: boolean,
  options: NormalizedPostgresConnectorOptions,
): Schema {
  switch (logicalType) {
    case 'geometry': return Geometry.schema().withOptional(optional);
    case 'geography': return geographySchema(optional);
    case 'enum':
      return Schema.primitive('string', {
        name: 'io.debezium.data.Enum',
        version: 1,
        optional,
        parameters: { allowed: (column.enumValues ?? []).join(',') },
      });
    case 'hstore':
      if (options.hstoreHandlingMode === 'map') return Schema.map(Schema.STRING_SCHEMA, optionalString, { optional });
      return options.hstoreHandlingMode === 'json'
        ? Schema.primitive('string', { name: 'io.debezium.data.Json', version: 1, optional })
        : Schema.primitive('string', { optional });
    case 'ltree':
      return Schema.primitive('string', { name: 'io.debezium.data.Ltree', version: 1, optional });
    case 'vector':
      return Schema.array(Schema.FLOAT64_SCHEMA, { name: 'io.debezium.data.DoubleVector', version: 1, optional });
    case 'halfvec':
      return Schema.array(Schema.FLOAT32_SCHEMA, { name: 'io.debezium.data.FloatVector', version: 1, optional });
    case 'sparsevec':
      return Schema.struct([
        { name: 'dimensions', schema: Schema.INT16_SCHEMA },
        { name: 'vector', schema: Schema.map(Schema.INT16_SCHEMA, Schema.FLOAT64_SCHEMA) },
      ], { name: SPARSE_VECTOR_SCHEMA_NAME, version: 1, doc: 'Sparse double vector', optional });
  }
}

function numericColumnSchema(typeModifier: number, mode: 'precise' | 'string' | 'double', optional: boolean): Schema {
  if (mode === 'string') return Schema.primitive('string', { optional });
  if (mode === 'double') return Schema.primitive('float64', { optional });
  if (typeModifier < 0) return variableScaleDecimalSchema(optional);
  const encoded = typeModifier - 4;
  const precision = (encoded >>> 16) & 0xffff;
  const rawScale = encoded & 0x7ff;
  const scale = (rawScale & 0x400) === 0 ? rawScale : rawScale - 0x800;
  return decimalSchema(scale, { optional, ...(precision === 0 ? {} : { precision }) });
}

function decimalColumnSchema(mode: 'precise' | 'string' | 'double', scale: number, optional: boolean): Schema {
  if (mode === 'string') return Schema.primitive('string', { optional });
  if (mode === 'double') return Schema.primitive('float64', { optional });
  return decimalSchema(scale, { optional });
}

function toConnectValue(
  schema: Schema,
  value: unknown,
  column: ChangeRecordColumnMetadata,
  options: NormalizedPostgresConnectorOptions,
): unknown {
  if (value === null || value === undefined) return null;
  // Connect decimals have no NaN or infinity. Debezium sends null for them as well.
  if (isSpecialNumber(value) && isDecimalSchema(schema)) return null;
  if (schema.name === 'io.debezium.data.VariableScaleDecimal') {
    if (!isPreciseDecimal(value)) throw new TypeError('PostgreSQL numeric field ' + column.name + ' requires a precise decimal value');
    return new Struct(schema).put('scale', value.scale).put('value', value.value);
  }
  if (schema.name === 'org.apache.kafka.connect.data.Decimal') {
    if (!isPreciseDecimal(value)) throw new TypeError('PostgreSQL decimal field ' + column.name + ' requires a precise decimal value');
    return value.value;
  }
  if (schema.name === SPARSE_VECTOR_SCHEMA_NAME) {
    if (!isRecord(value) || !isRecord(value.vector)) {
      throw new TypeError('PostgreSQL sparse vector field ' + column.name + ' requires dimensions and elements');
    }
    return new Struct(schema)
      .put('dimensions', value.dimensions)
      .put('vector', new Map(Object.entries(value.vector).map(([index, element]) => [Number(index), element])));
  }
  if (schema.name === Point.LOGICAL_NAME) {
    if (!isRecord(value)) throw new TypeError('PostgreSQL point field ' + column.name + ' requires coordinates');
    return Point.createValue(
      schema,
      geometricNumber(value.x, 'point x coordinate', column.name),
      geometricNumber(value.y, 'point y coordinate', column.name),
    );
  }
  if (schema.name === Circle.LOGICAL_NAME) {
    if (!isRecord(value) || !isRecord(value.center)) {
      throw new TypeError('PostgreSQL circle field ' + column.name + ' requires a center and radius');
    }
    return Circle.createValue(
      schema,
      geometricNumber(value.center.x, 'circle center x coordinate', column.name),
      geometricNumber(value.center.y, 'circle center y coordinate', column.name),
      geometricNumber(value.radius, 'circle radius', column.name),
    );
  }
  if (schema.name === Line.LOGICAL_NAME) {
    if (!isRecord(value)) throw new TypeError('PostgreSQL line field ' + column.name + ' requires coefficients');
    return Line.createValue(
      schema,
      geometricNumber(value.a, 'line coefficient a', column.name),
      geometricNumber(value.b, 'line coefficient b', column.name),
      geometricNumber(value.c, 'line coefficient c', column.name),
    );
  }
  if (schema.name === Geometry.LOGICAL_NAME || schema.name === Geography.LOGICAL_NAME) {
    if (!isRecord(value) || !(value.wkb instanceof Uint8Array)) {
      throw new TypeError('PostgreSQL geometry field ' + column.name + ' requires WKB bytes');
    }
    const rawSrid = value.srid;
    if (rawSrid !== null && rawSrid !== undefined && typeof rawSrid !== 'number') {
      throw new TypeError('PostgreSQL geometry field ' + column.name + ' has an invalid SRID');
    }
    const srid = typeof rawSrid === 'number' ? rawSrid : null;
    if (schema.name === Geography.LOGICAL_NAME) return Geography.createValue(schema, value.wkb, srid);
    const extensions = isRecord(value.extensions) ? value.extensions as Record<string, string> : null;
    return Geometry.createValue(schema, value.wkb, srid, extensions);
  }
  if (schema.type === 'array' && Array.isArray(value)) {
    return value.map((member) => toConnectValue(schema.valueSchema!, member, column, options));
  }
  if (schema.name === 'io.debezium.data.Json' && typeof value !== 'string') return stringifyJson(value);
  if (schema.type === 'map' && isRecord(value)) {
    return Object.fromEntries(Object.entries(value).map(([key, member]) => [key, member === null ? null : String(member)]));
  }
  if (schema.type === 'bytes' && value instanceof Uint8Array) return value;
  if (schema.type === 'string') {
    if (typeof value === 'string') return value;
    if (value instanceof Uint8Array) return Buffer.from(value).toString('base64');
    if (typeof value === 'number' || typeof value === 'bigint' || typeof value === 'boolean') return String(value);
    if (isRecord(value) || Array.isArray(value)) return stringifyJson(value);
  }
  if ((schema.type === 'int8' || schema.type === 'int16' || schema.type === 'int32') && typeof value === 'bigint') {
    return Number(value);
  }
  if (schema.type === 'int64' && typeof value === 'number' && Number.isSafeInteger(value)) return BigInt(value);
  if ((schema.type === 'float32' || schema.type === 'float64') &&
    (typeof value === 'bigint' || isSpecialNumber(value))) return Number(value);
  return value;
}

function isDecimalSchema(schema: Schema): boolean {
  return schema.name === 'org.apache.kafka.connect.data.Decimal' ||
    schema.name === 'io.debezium.data.VariableScaleDecimal';
}

function geometricNumber(value: unknown, description: string, columnName: string): number {
  if (typeof value === 'number') return value;
  if (value === 'NaN') return Number.NaN;
  if (value === 'Infinity') return Number.POSITIVE_INFINITY;
  if (value === '-Infinity') return Number.NEGATIVE_INFINITY;
  throw new TypeError('PostgreSQL ' + description + ' for field ' + columnName + ' must be a number');
}

function inferFields(samples: readonly (JsonObject | null)[]): readonly ChangeRecordColumnMetadata[] {
  const names = new Set<string>();
  for (const sample of samples) if (sample !== null) Object.keys(sample).forEach((name) => names.add(name));
  return [...names].map((name) => ({ name, nativeType: -1, nativeTypeModifier: -1 }));
}

function geographySchema(optionalField: boolean): Schema {
  return Schema.struct([
    { name: Geography.WKB_FIELD, schema: Schema.BYTES_SCHEMA },
    { name: Geography.SRID_FIELD, schema: Schema.primitive('int32', { optional: true }) },
  ], {
    name: Geography.LOGICAL_NAME,
    version: 1,
    doc: 'Geography',
    optional: optionalField,
  });
}

function isGeometryValue(value: unknown): value is JsonObject {
  return isRecord(value) && value['wkb'] instanceof Uint8Array &&
    (Object.hasOwn(value, 'srid') || Object.hasOwn(value, 'extensions'));
}

function inferSchema(samples: readonly unknown[], optionalField: boolean): Schema {
  const value = samples.find((item) => item !== null && item !== undefined);
  if (isGeometryValue(value)) return Geometry.schema();
  if (typeof value === 'boolean') return Schema.primitive('boolean', { optional: optionalField });
  if (typeof value === 'number') {
    return Number.isInteger(value) && value >= -2_147_483_648 && value <= 2_147_483_647
      ? Schema.primitive('int32', { optional: optionalField })
      : Schema.primitive('float64', { optional: optionalField });
  }
  if (typeof value === 'bigint') return Schema.primitive('int64', { optional: optionalField });
  if (value instanceof Uint8Array) return Schema.primitive('bytes', { optional: optionalField });
  if (Array.isArray(value)) {
    const member = value.find((item) => item !== null && item !== undefined);
    return Schema.array(inferSchema(member === undefined ? [] : [member], true), { optional: optionalField });
  }
  if (isRecord(value) && Object.values(value).every((member) => member === null || typeof member === 'string')) {
    return Schema.map(Schema.STRING_SCHEMA, optionalString, { optional: optionalField });
  }
  return Schema.primitive('string', { optional: optionalField });
}

function valuesFor(name: string, samples: readonly (JsonObject | null)[]): readonly unknown[] {
  return samples.flatMap((sample) => sample !== null && Object.hasOwn(sample, name) ? [sample[name]] : []);
}

function arrayDimensions(samples: readonly unknown[]): number {
  const depth = (value: unknown): number => Array.isArray(value) ? 1 + depth(value[0]) : 0;
  return Math.max(1, ...samples.map(depth));
}

function postgresColumnMetadata(
  column: ChangeRecordColumnMetadata,
  dataCollection: string,
  optional = column.optional ?? true,
): RelationalColumnMetadata {
  const typeName = column.typeName ?? `oid_${column.nativeType}`;
  return Object.freeze({
    name: column.name,
    dataCollection,
    jdbcType: column.jdbcType ?? 1111,
    nativeType: column.nativeType,
    typeName,
    typeExpression: column.typeExpression ?? typeName,
    length: column.length ?? null,
    scale: column.scale ?? null,
    optional,
    hasDefaultValue: column.hasDefaultValue ?? false,
    defaultValue: column.defaultValue,
    charsetName: column.charsetName ?? null,
    comment: column.comment ?? null,
  });
}

function postgresCollectionFromTopic(topic: string, topicPrefix: string): string {
  const prefix = `${topicPrefix}.`;
  return topic.startsWith(prefix) ? topic.slice(prefix.length) : topic;
}

function fallbackPostgresCollectionId(collection: string, catalog: string) {
  const separator = collection.lastIndexOf('.');
  return dataCollectionId({
    identifier: collection,
    catalog,
    ...(separator < 0 ? {} : { schema: collection.slice(0, separator) }),
    table: separator < 0 ? collection : collection.slice(separator + 1),
  });
}

function asInt64(value: unknown): bigint {
  if (typeof value === 'bigint') return value;
  if (typeof value === 'number' && Number.isSafeInteger(value)) return BigInt(value);
  if (typeof value === 'string' && /^-?\d+$/.test(value)) return BigInt(value);
  throw new TypeError('Expected an integer value for PostgreSQL Connect data');
}

function asOptionalInt64(value: unknown): bigint | null {
  return value === null || value === undefined ? null : asInt64(value);
}

function stringValue(value: unknown): string {
  if (typeof value === 'string') return value;
  if (value === null || value === undefined) return '';
  return String(value);
}

function nullableString(value: unknown): string | null {
  if (value === null || value === undefined) return null;
  return typeof value === 'string' ? value : String(value);
}

function isPreciseDecimal(value: unknown): value is PreciseDecimal {
  return typeof value === 'object' && value !== null && !Array.isArray(value) &&
    Number.isInteger((value as { scale?: unknown }).scale) &&
    (value as { value?: unknown }).value instanceof Uint8Array;
}

function isRecord(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value) && !(value instanceof Uint8Array);
}

function stringifyJson(value: unknown): string {
  return JSON.stringify(value, (_key, member: unknown) => {
    if (typeof member === 'bigint') return member.toString();
    if (member instanceof Uint8Array) return Buffer.from(member).toString('base64');
    return member;
  }) ?? 'null';
}
