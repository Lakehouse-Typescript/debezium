import { Schema, Struct, type SchemaFieldDefinition } from './data.js';
import { SourceRecord, type RecordHeader } from './record.js';
import type {
  SchemaChangeColumnMetadata,
  SchemaChangeTableEntry as CoreSchemaChangeTableEntry,
  SchemaChangeTableMetadata,
} from '../core/types.js';

export type SchemaChangeTableType = 'CREATE' | 'ALTER' | 'DROP' | 'TRUNCATE';
export type SchemaChangeColumn = SchemaChangeColumnMetadata;
export type SchemaChangeTable = SchemaChangeTableMetadata;
export type SchemaChangeTableEntry = CoreSchemaChangeTableEntry;

export interface SchemaChangeRecordOptions {
  readonly topicPrefix: string;
  readonly sourcePartition: Readonly<Record<string, unknown>>;
  readonly sourceOffset: Readonly<Record<string, unknown>>;
  readonly source: Struct;
  readonly databaseName: string | null;
  readonly schemaName?: string | null;
  readonly ddl?: string | null;
  readonly tableChanges: readonly SchemaChangeTableEntry[];
  readonly timestamp: number;
  readonly headers?: readonly RecordHeader[];
}

/** Builds Debezium's public schema-history records using Kafka Connect schemas and structs. */
export class SchemaChangeRecordBuilder {
  readonly keySchema: Schema;
  readonly valueSchema: Schema;
  private readonly columnSchema: Schema;
  private readonly tableSchema: Schema;
  private readonly changeSchema: Schema;

  constructor(connectorName: string, sourceSchema: Schema) {
    if (connectorName.length === 0) throw new TypeError('Schema change connector name must be non-empty');
    if (sourceSchema.type !== 'struct') throw new TypeError('Schema change source schema must be a struct');

    this.keySchema = Schema.struct([
      { name: 'databaseName', schema: Schema.STRING_SCHEMA },
    ], { name: `io.debezium.connector.${connectorName}.SchemaChangeKey`, version: 1 });

    this.columnSchema = Schema.struct([
      { name: 'name', schema: Schema.STRING_SCHEMA },
      { name: 'jdbcType', schema: Schema.INT32_SCHEMA },
      { name: 'nativeType', schema: optionalInt32() },
      { name: 'typeName', schema: Schema.STRING_SCHEMA },
      { name: 'typeExpression', schema: optionalString() },
      { name: 'charsetName', schema: optionalString() },
      { name: 'length', schema: optionalInt32() },
      { name: 'scale', schema: optionalInt32() },
      { name: 'position', schema: Schema.INT32_SCHEMA },
      { name: 'optional', schema: optionalBoolean() },
      { name: 'autoIncremented', schema: optionalBoolean() },
      { name: 'generated', schema: optionalBoolean() },
      { name: 'comment', schema: optionalString() },
      { name: 'defaultValueExpression', schema: optionalString() },
      { name: 'enumValues', schema: Schema.array(Schema.STRING_SCHEMA, { optional: true }) },
    ], { name: 'io.debezium.connector.schema.Column', version: 1 });

    this.tableSchema = Schema.struct([
      { name: 'defaultCharsetName', schema: optionalString() },
      { name: 'primaryKeyColumnNames', schema: Schema.array(Schema.STRING_SCHEMA, { optional: true }) },
      { name: 'columns', schema: Schema.array(this.columnSchema) },
      { name: 'comment', schema: optionalString() },
    ], { name: 'io.debezium.connector.schema.Table', version: 1, optional: true });

    this.changeSchema = Schema.struct([
      { name: 'type', schema: Schema.STRING_SCHEMA },
      { name: 'id', schema: Schema.STRING_SCHEMA },
      { name: 'table', schema: this.tableSchema },
    ], { name: 'io.debezium.connector.schema.Change', version: 1 });

    const valueFields: SchemaFieldDefinition[] = [
      { name: 'source', schema: sourceSchema },
      { name: 'ts_ms', schema: Schema.INT64_SCHEMA },
      { name: 'databaseName', schema: optionalString() },
      { name: 'schemaName', schema: optionalString() },
      { name: 'ddl', schema: optionalString() },
      { name: 'tableChanges', schema: Schema.array(this.changeSchema) },
    ];
    this.valueSchema = Schema.struct(valueFields, {
      name: `io.debezium.connector.${connectorName}.SchemaChangeValue`,
      version: 1,
    });
  }

  create(options: SchemaChangeRecordOptions): SourceRecord {
    const key = new Struct(this.keySchema).put('databaseName', options.databaseName ?? '');
    const tableChanges = options.tableChanges.map((change) => {
      const table = change.table === null ? null : this.toTableStruct(change.table);
      return new Struct(this.changeSchema)
        .put('type', change.type)
        .put('id', change.id ?? `${quoteId(change.database)}.${quoteId(change.name)}`)
        .put('table', table);
    });
    const value = new Struct(this.valueSchema)
      .put('source', options.source)
      .put('ts_ms', BigInt(options.timestamp))
      .put('databaseName', options.databaseName)
      .put('schemaName', options.schemaName ?? null)
      .put('ddl', options.ddl ?? null)
      .put('tableChanges', tableChanges);

    return new SourceRecord({
      sourcePartition: options.sourcePartition,
      sourceOffset: options.sourceOffset,
      topic: options.topicPrefix,
      kafkaPartition: 0,
      keySchema: this.keySchema,
      key,
      valueSchema: this.valueSchema,
      value: value.validate(),
      timestamp: options.timestamp,
      ...(options.headers === undefined ? {} : { headers: options.headers }),
    });
  }

  private toTableStruct(table: SchemaChangeTable): Struct {
    const columns = table.columns.map((column) => new Struct(this.columnSchema)
      .put('name', column.name)
      .put('jdbcType', column.jdbcType)
      .put('nativeType', column.nativeType ?? null)
      .put('typeName', column.typeName)
      .put('typeExpression', column.typeExpression ?? null)
      .put('charsetName', column.charsetName ?? null)
      .put('length', column.length ?? null)
      .put('scale', column.scale ?? null)
      .put('position', column.position)
      .put('optional', column.optional ?? null)
      .put('autoIncremented', column.autoIncremented ?? null)
      .put('generated', column.generated ?? null)
      .put('comment', column.comment ?? null)
      .put('defaultValueExpression', column.defaultValueExpression ?? null)
      .put('enumValues', column.enumValues == null || column.enumValues.length === 0
        ? null
        : [...column.enumValues])
      .validate());

    return new Struct(this.tableSchema)
      .put('defaultCharsetName', table.defaultCharsetName ?? null)
      .put('primaryKeyColumnNames', [...table.primaryKeyColumnNames])
      .put('columns', columns)
      .put('comment', table.comment ?? null)
      .validate();
  }
}

function optionalString(): Schema {
  return Schema.primitive('string', { optional: true });
}

function optionalInt32(): Schema {
  return Schema.primitive('int32', { optional: true });
}

function optionalBoolean(): Schema {
  return Schema.primitive('boolean', { optional: true });
}

function quoteId(value: string): string {
  return `"${value.replaceAll('"', '""')}"`;
}
