import { ConnectDataError, Schema, Struct, type SchemaOptions } from '../connect/data.js';
import { Envelope } from '../connect/envelope.js';
import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';

const SOURCE_SCHEMA_KEY = 'sourceSchema';
const SOURCE_COLUMN_NAME = '__debezium.source.column.name';
const SOURCE_COLUMN_TYPE = '__debezium.source.column.type';
const SOURCE_COLUMN_LENGTH = '__debezium.source.column.length';
const SOURCE_COLUMN_SCALE = '__debezium.source.column.scale';
const SOURCE_COLUMN_COMMENT = '__debezium.source.column.comment';
const MISSING_COLUMN_METADATA_MESSAGE = 'Ensure that enable configurations "column.propagate.source.type" or "datatype.propagate.source.type" and the value is set to ".*"';

type SchemaNameAdjustmentMode = 'none' | 'avro' | 'avro_unicode';

/** Adds original source column metadata to relational Debezium envelopes. */
export class ExtractSchemaToNewRecord<R extends ConnectRecord<R>> implements Transformation<R> {
  private schemaNameAdjustmentMode: SchemaNameAdjustmentMode = 'none';

  configure(config: Readonly<Record<string, unknown>>): void {
    const value = config['schema.name.adjustment.mode'] ?? 'none';
    if (typeof value !== 'string') throw new ConnectDataError('schema.name.adjustment.mode must be none, avro, or avro_unicode');
    const normalized = value.trim().toLowerCase();
    if (normalized !== 'none' && normalized !== 'avro' && normalized !== 'avro_unicode') {
      throw new ConnectDataError('schema.name.adjustment.mode must be none, avro, or avro_unicode');
    }
    this.schemaNameAdjustmentMode = normalized;
  }

  apply(record: R): R {
    if (record.value === null || record.valueSchema === null || !Envelope.isEnvelopeSchema(record.valueSchema)) return record;
    if (!(record.value instanceof Struct)) {
      throw new ConnectDataError('ExtractSchemaToNewRecord requires a schema-aware Debezium envelope');
    }

    const afterField = record.valueSchema.field(Envelope.FieldName.AFTER);
    const beforeField = record.valueSchema.field(Envelope.FieldName.BEFORE);
    const after = record.value.get<unknown>(Envelope.FieldName.AFTER);
    const before = record.value.get<unknown>(Envelope.FieldName.BEFORE);
    if (after === null && before === null) return record;

    const rowSchema = afterField?.schema ?? beforeField?.schema;
    if (rowSchema === undefined || rowSchema.type !== 'struct') {
      throw new ConnectDataError('ExtractSchemaToNewRecord requires a struct row schema in the Debezium envelope');
    }

    const source = record.value.get<unknown>(Envelope.FieldName.SOURCE);
    if (!(source instanceof Struct)) {
      throw new ConnectDataError('ExtractSchemaToNewRecord requires a source struct in the Debezium envelope');
    }
    const sourceTable = source.get<unknown>('table');
    if (typeof sourceTable !== 'string') {
      throw new ConnectDataError('ExtractSchemaToNewRecord requires the source table name');
    }

    if (record.valueSchema.field(SOURCE_SCHEMA_KEY) !== undefined) {
      throw new ConnectDataError(`Debezium envelope already contains the ${SOURCE_SCHEMA_KEY} field`);
    }
    const sourceSchemaValue = buildSourceSchemaValue(rowSchema, sourceTable, this.schemaNameAdjustmentMode);
    const valueSchema = Schema.struct([
      ...record.valueSchema.fields.map((field) => ({ name: field.name, schema: field.schema })),
      { name: SOURCE_SCHEMA_KEY, schema: sourceSchemaValue.schema },
    ], copySchemaOptions(record.valueSchema));
    const value = new Struct(valueSchema);
    for (const field of record.valueSchema.fields) {
      if (!record.value.has(field.name)) continue;
      const member = record.value.get<unknown>(field.name);
      if (member !== null) value.put(field.name, member);
    }
    value.put(SOURCE_SCHEMA_KEY, sourceSchemaValue.value);

    return record.newRecord(
      record.topic,
      record.kafkaPartition,
      record.keySchema,
      record.key,
      valueSchema,
      value,
      record.timestamp,
      record.headers,
    );
  }

  close(): void {}
}

function buildSourceSchemaValue(
  rowSchema: Schema,
  tableName: string,
  adjustmentMode: SchemaNameAdjustmentMode,
): { readonly schema: Schema; readonly value: Struct } {
  const columnSchema = Schema.struct([
    { name: 'name', schema: Schema.STRING_SCHEMA },
    { name: 'typeName', schema: Schema.STRING_SCHEMA },
    { name: 'length', schema: Schema.primitive('int32', { optional: true }) },
    { name: 'scale', schema: Schema.primitive('int32', { optional: true }) },
    { name: 'comment', schema: Schema.primitive('string', { optional: true }) },
  ], {
    name: adjustSchemaName('io.debezium.connector.source.schema.Column', adjustmentMode),
    version: 1,
  });
  const tableSchema = Schema.struct([
    { name: 'columns', schema: Schema.array(columnSchema) },
  ], {
    name: 'io.debezium.connector.source.schema.Table',
    version: 1,
  });
  const schema = Schema.struct([
    { name: 'id', schema: Schema.STRING_SCHEMA },
    { name: 'table', schema: tableSchema },
  ], {
    name: adjustSchemaName('io.debezium.connector.source.Schema', adjustmentMode),
    version: 1,
  });

  const columns = rowSchema.fields.map((field) => {
    const parameters = field.schema.parameters;
    const name = parameters[SOURCE_COLUMN_NAME];
    const typeName = parameters[SOURCE_COLUMN_TYPE];
    if (name === undefined || typeName === undefined) throw new ConnectDataError(MISSING_COLUMN_METADATA_MESSAGE);
    return new Struct(columnSchema)
      .put('name', name)
      .put('typeName', typeName)
      .put('length', optionalInteger(parameters[SOURCE_COLUMN_LENGTH], 'length'))
      .put('scale', optionalInteger(parameters[SOURCE_COLUMN_SCALE], 'scale'))
      .put('comment', parameters[SOURCE_COLUMN_COMMENT] ?? null);
  });
  const table = new Struct(tableSchema).put('columns', columns);
  const value = new Struct(schema).put('id', tableName).put('table', table);
  return { schema, value };
}

function optionalInteger(value: string | undefined, name: string): number | null {
  if (value === undefined) return null;
  if (!/^-?\d+$/.test(value)) throw new ConnectDataError(`Source column ${name} metadata must be an integer`);
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < -2_147_483_648 || parsed > 2_147_483_647) {
    throw new ConnectDataError(`Source column ${name} metadata must fit a signed 32-bit integer`);
  }
  return parsed;
}

function copySchemaOptions(schema: Schema): SchemaOptions {
  return {
    optional: schema.optional,
    ...(schema.name === undefined ? {} : { name: schema.name }),
    ...(schema.version === undefined ? {} : { version: schema.version }),
    ...(schema.doc === undefined ? {} : { doc: schema.doc }),
    parameters: schema.parameters,
  };
}

function adjustSchemaName(name: string, mode: SchemaNameAdjustmentMode): string {
  if (mode === 'none') return name;
  let adjusted = '';
  for (let index = 0; index < name.length; index++) {
    const codeUnit = name.charCodeAt(index);
    const isFirst = index === 0;
    const valid = isFirst
      ? isAsciiLetter(codeUnit) || (mode === 'avro' && codeUnit === 0x5f)
      : isAsciiLetter(codeUnit) || isAsciiDigit(codeUnit) || codeUnit === 0x5f || codeUnit === 0x2e;
    if (valid) {
      adjusted += name[index];
      continue;
    }
    if (mode === 'avro_unicode') {
      let hex = codeUnit.toString(16);
      if (hex.length <= 2) hex = '00' + hex;
      adjusted += '_u' + hex;
    } else {
      adjusted += '_';
      if (isFirst && isAsciiDigit(codeUnit)) adjusted += name[index];
    }
  }
  return adjusted;
}

function isAsciiLetter(codeUnit: number): boolean {
  return (codeUnit >= 0x41 && codeUnit <= 0x5a) || (codeUnit >= 0x61 && codeUnit <= 0x7a);
}

function isAsciiDigit(codeUnit: number): boolean {
  return codeUnit >= 0x30 && codeUnit <= 0x39;
}
