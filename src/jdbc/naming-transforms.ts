import { ConnectDataError, Schema, Struct } from '../connect/data.js';
import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';

export type JdbcNamingStyle = 'snake_case' | 'camel_case' | 'UPPER_CASE' | 'lower_case' | 'default';

/** Renames record topics for JDBC sink collection naming. */
export class CollectionNameTransformation<R extends ConnectRecord<R>> implements Transformation<R> {
  private prefix = '';
  private suffix = '';
  private style: JdbcNamingStyle = 'default';

  constructor(config: Readonly<Record<string, unknown>> = {}) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    this.prefix = readString(config['collection.naming.prefix'], '', 'collection.naming.prefix');
    this.suffix = readString(config['collection.naming.suffix'], '', 'collection.naming.suffix');
    this.style = readStyle(config['collection.naming.style']);
  }

  apply(record: R): R {
    if (record.topic === null) return record;
    const topic = this.prefix + applyNamingStyle(record.topic, this.style) + this.suffix;
    return record.newRecord(topic, record.kafkaPartition, record.keySchema, record.key, record.valueSchema,
      record.value, record.timestamp, record.headers);
  }

  close(): void {}
}

/** Renames JDBC sink key and value struct fields, including Debezium before/after rows. */
export class FieldNameTransformation<R extends ConnectRecord<R>> implements Transformation<R> {
  private prefix = '';
  private suffix = '';
  private style: JdbcNamingStyle = 'default';

  constructor(config: Readonly<Record<string, unknown>> = {}) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    this.prefix = readString(config['column.naming.prefix'], '', 'column.naming.prefix');
    this.suffix = readString(config['column.naming.suffix'], '', 'column.naming.suffix');
    this.style = readStyle(config['column.naming.style']);
  }

  apply(record: R): R {
    const schema = record.valueSchema;
    const key = record.keySchema?.type === 'struct'
      ? transformStruct(record.keySchema, record.key, (name) => this.transformName(name))
      : { schema: record.keySchema, value: record.key };
    if (schema === null || schema.type !== 'struct') {
      // A tombstone has to carry the same key fields as the rows that it deletes.
      return key.schema === record.keySchema ? record : record.newRecord(record.topic, record.kafkaPartition,
        key.schema, key.value, schema, record.value, record.timestamp, record.headers);
    }

    const value = isDebeziumEnvelope(schema)
      ? transformEnvelope(schema, record.value, (name) => this.transformName(name))
      : transformStruct(schema, record.value, (name) => this.transformName(name));
    return record.newRecord(record.topic, record.kafkaPartition, key.schema, key.value, value.schema, value.value,
      record.timestamp, record.headers);
  }

  close(): void {}

  private transformName(name: string): string {
    return this.prefix + applyNamingStyle(name, this.style) + this.suffix;
  }
}

export function applyNamingStyle(value: string, style: JdbcNamingStyle): string {
  switch (style) {
    case 'snake_case':
      return value.replace(/(?<=[a-z])(?=[A-Z])|(?<=[a-zA-Z])(?=\d)|(?<=\d)(?=[a-zA-Z])|\./g, '_').toLowerCase();
    case 'camel_case': {
      const words = value.split(/[._]+/).filter((word) => word.length > 0);
      return words.map((word, index) => index === 0
        ? word.toLowerCase()
        : word[0]!.toUpperCase() + word.slice(1).toLowerCase()).join('');
    }
    case 'UPPER_CASE': return value.toUpperCase();
    case 'lower_case': return value.toLowerCase();
    default: return value;
  }
}

function transformEnvelope(
  schema: Schema,
  value: unknown,
  rename: (name: string) => string,
): { readonly schema: Schema; readonly value: Struct | null } {
  if (value !== null && !(value instanceof Struct)) throw new ConnectDataError('FieldNameTransformation expected a struct envelope');
  const fields = schema.fields.map((field) => {
    if ((field.name === 'before' || field.name === 'after') && field.schema.type === 'struct') {
      const nested = transformStructSchema(field.schema, rename);
      return { name: field.name, schema: nested.schema };
    }
    return { name: field.name, schema: field.schema };
  });
  const outputSchema = schemaWithFields(schema, fields, (fieldName, value) => {
    const field = schema.field(fieldName);
    if ((fieldName === 'before' || fieldName === 'after') && field?.schema.type === 'struct') {
      return transformStruct(field.schema, value, rename).value;
    }
    return value;
  });
  if (value === null) return { schema: outputSchema, value: null };
  const output = new Struct(outputSchema);
  for (const field of schema.fields) {
    if (!value.has(field.name)) continue;
    const source = value.get(field.name);
    const targetField = outputSchema.field(field.name)!;
    const nestedSchema = field.schema;
    const transformed = (field.name === 'before' || field.name === 'after') && nestedSchema.type === 'struct'
      ? transformStruct(nestedSchema, source, rename).value
      : source;
    if (transformed !== null) output.put(targetField.name, transformed);
  }
  return { schema: outputSchema, value: output };
}

function transformStruct(
  schema: Schema,
  value: unknown,
  rename: (name: string) => string,
): { readonly schema: Schema; readonly value: Struct | null } {
  if (value !== null && !(value instanceof Struct)) throw new ConnectDataError('FieldNameTransformation expected a struct');
  const result = transformStructSchema(schema, rename);
  if (value === null) return { schema: result.schema, value: null };
  const output = new Struct(result.schema);
  for (const field of schema.fields) {
    if (!value.has(field.name)) continue;
    const fieldValue = value.get(field.name);
    if (fieldValue !== null) output.put(rename(field.name), fieldValue);
  }
  return { schema: result.schema, value: output };
}

function transformStructSchema(
  schema: Schema,
  rename: (name: string) => string,
): { readonly schema: Schema } {
  const fields = schema.fields.map((field) => ({ name: rename(field.name), schema: field.schema }));
  const options = schemaOptions(schema);
  const withoutDefault = Schema.struct(fields, options);
  if (!schema.hasDefaultValue) return { schema: withoutDefault };
  if (!(schema.defaultValue instanceof Struct)) {
    throw new ConnectDataError('FieldNameTransformation cannot rename a non-struct schema default');
  }
  const defaultValue = new Struct(withoutDefault);
  for (const field of schema.fields) {
    if (!schema.defaultValue.has(field.name)) continue;
    const value = schema.defaultValue.get(field.name);
    if (value !== null) defaultValue.put(rename(field.name), value);
  }
  return { schema: Schema.struct(fields, { ...options, defaultValue }) };
}

function schemaWithFields(
  schema: Schema,
  fields: readonly { readonly name: string; readonly schema: Schema }[],
  transformDefaultField: (name: string, value: unknown) => unknown = (_name, value) => value,
): Schema {
  const options = schemaOptions(schema);
  const withoutDefault = Schema.struct(fields, options);
  if (!schema.hasDefaultValue) return withoutDefault;
  if (!(schema.defaultValue instanceof Struct)) {
    throw new ConnectDataError('FieldNameTransformation cannot copy a non-struct schema default');
  }
  const defaultValue = new Struct(withoutDefault);
  for (const field of schema.fields) {
    if (!schema.defaultValue.has(field.name)) continue;
    const value = transformDefaultField(field.name, schema.defaultValue.get(field.name));
    if (value !== null) defaultValue.put(field.name, value);
  }
  return Schema.struct(fields, { ...options, defaultValue });
}

function schemaOptions(schema: Schema): {
  name?: string;
  version?: number;
  doc?: string;
  optional?: boolean;
  parameters?: Readonly<Record<string, string>>;
} {
  return {
    ...(schema.name === undefined ? {} : { name: schema.name }),
    ...(schema.version === undefined ? {} : { version: schema.version }),
    ...(schema.doc === undefined ? {} : { doc: schema.doc }),
    ...(schema.optional ? { optional: true } : {}),
    ...(Object.keys(schema.parameters).length === 0 ? {} : { parameters: schema.parameters }),
  };
}

function isDebeziumEnvelope(schema: Schema): boolean {
  return schema.name?.endsWith('.Envelope') ?? false;
}

function readString(value: unknown, fallback: string, name: string): string {
  if (value === undefined || value === null) return fallback;
  if (typeof value !== 'string') throw new ConnectDataError(`${name} must be a string`);
  return value;
}

function readStyle(value: unknown): JdbcNamingStyle {
  if (value === undefined || value === null || value === '') return 'default';
  if (typeof value !== 'string') throw new ConnectDataError('naming style must be a string');
  const normalized = value.trim().toLowerCase();
  const styles: Readonly<Record<string, JdbcNamingStyle>> = {
    snake_case: 'snake_case',
    camel_case: 'camel_case',
    upper_case: 'UPPER_CASE',
    lower_case: 'lower_case',
    default: 'default',
    snakecase: 'snake_case',
    camelcase: 'camel_case',
  };
  const style = styles[normalized];
  if (style === undefined) throw new ConnectDataError(`Unknown naming style ${value}`);
  return style;
}
