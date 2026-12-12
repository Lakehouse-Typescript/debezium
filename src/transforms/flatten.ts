import { ConnectDataError, Schema, Struct, type SchemaFieldDefinition, type SchemaOptions } from '../connect/data.js';
import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';

export type FlattenTarget = 'key' | 'value';

export class Flatten<R extends ConnectRecord<R>> implements Transformation<R> {
  private delimiter = '.';
  private replaceNullWithDefault = false;

  constructor(
    private readonly target: FlattenTarget = 'value',
    config: Readonly<Record<string, unknown>> = {},
  ) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    const delimiter = config['delimiter'];
    if (delimiter !== undefined && typeof delimiter !== 'string') {
      throw new ConnectDataError('delimiter must be a string');
    }
    this.delimiter = delimiter === undefined ? '.' : delimiter;
    if (this.delimiter.length === 0) throw new ConnectDataError('delimiter must not be empty');
    this.replaceNullWithDefault = readBoolean(config['replace.null.with.default'], false);
  }

  apply(record: R): R {
    const schema = this.target === 'key' ? record.keySchema : record.valueSchema;
    const value = this.target === 'key' ? record.key : record.value;
    if (value === null) return record;

    let transformedSchema = schema;
    let transformedValue: unknown;
    if (schema === null) {
      transformedValue = flattenSchemaless(value, this.delimiter);
    } else if (schema.type === 'struct' && value instanceof Struct) {
      const flattened = flattenStruct(value, schema, this.delimiter, this.replaceNullWithDefault);
      transformedSchema = flattened.schema;
      transformedValue = flattened.value;
    } else {
      throw new ConnectDataError('Flatten ' + this.target + ' requires a map or struct');
    }

    if (this.target === 'key') {
      return record.newRecord(
        record.topic, record.kafkaPartition, transformedSchema, transformedValue,
        record.valueSchema, record.value, record.timestamp, record.headers,
      );
    }
    return record.newRecord(
      record.topic, record.kafkaPartition, record.keySchema, record.key,
      transformedSchema, transformedValue, record.timestamp, record.headers,
    );
  }

  close(): void {}
}

export class FlattenKey<R extends ConnectRecord<R>> extends Flatten<R> {
  constructor(config: Readonly<Record<string, unknown>> = {}) {
    super('key', config);
  }
}

export class FlattenValue<R extends ConnectRecord<R>> extends Flatten<R> {
  constructor(config: Readonly<Record<string, unknown>> = {}) {
    super('value', config);
  }
}

function flattenStruct(
  source: Struct,
  schema: Schema,
  delimiter: string,
  replaceNullWithDefault: boolean,
): { schema: Schema; value: Struct } {
  const definitions: SchemaFieldDefinition[] = [];
  const values = new Map<string, unknown>();
  collectStructFields(source, schema, '', false, delimiter, replaceNullWithDefault, definitions, values);
  const flattenedSchema = Schema.struct(definitions, copySchemaOptions(schema));
  const flattenedValue = new Struct(flattenedSchema);
  for (const field of flattenedSchema.fields) flattenedValue.put(field.name, values.get(field.name));
  return { schema: flattenedSchema, value: flattenedValue };
}

function collectStructFields(
  source: Struct | null,
  schema: Schema,
  prefix: string,
  parentOptional: boolean,
  delimiter: string,
  replaceNullWithDefault: boolean,
  definitions: SchemaFieldDefinition[],
  values: Map<string, unknown>,
): void {
  for (const field of schema.fields) {
    const name = prefix.length === 0 ? field.name : prefix + delimiter + field.name;
    let value = source === null
      ? null
      : source.has(field.name)
        ? source.get(field.name)
        : null;
    if (value === null && replaceNullWithDefault && field.schema.hasDefaultValue) {
      value = field.schema.defaultValue;
    }

    if (field.schema.type === 'struct') {
      if (value !== null && !(value instanceof Struct)) {
        throw new ConnectDataError('Flatten field ' + name + ' must be a struct');
      }
      collectStructFields(
        value as Struct | null,
        field.schema,
        name,
        parentOptional || field.schema.optional,
        delimiter,
        replaceNullWithDefault,
        definitions,
        values,
      );
      continue;
    }

    const outputSchema = parentOptional && !field.schema.optional
      ? field.schema.withOptional()
      : field.schema;
    definitions.push({ name, schema: outputSchema });
    values.set(name, value);
  }
}

function flattenSchemaless(value: unknown, delimiter: string): Record<string, unknown> | Map<unknown, unknown> {
  if (value instanceof Map) {
    const flattened = new Map<unknown, unknown>();
    collectMapEntries(value, '', delimiter, flattened);
    return flattened;
  }
  if (!isRecord(value)) throw new ConnectDataError('Flatten requires a schemaless map or object');
  const flattened: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
  collectObjectEntries(value, '', delimiter, flattened);
  return flattened;
}

function collectObjectEntries(
  source: Readonly<Record<string, unknown>>,
  prefix: string,
  delimiter: string,
  result: Record<string, unknown>,
): void {
  for (const [field, value] of Object.entries(source)) {
    const name = prefix.length === 0 ? field : prefix + delimiter + field;
    if (isRecord(value)) collectObjectEntries(value, name, delimiter, result);
    else result[name] = value;
  }
}

function collectMapEntries(
  source: ReadonlyMap<unknown, unknown>,
  prefix: string,
  delimiter: string,
  result: Map<unknown, unknown>,
): void {
  for (const [field, value] of source) {
    if (typeof field !== 'string') {
      result.set(field, value);
      continue;
    }
    const name = prefix.length === 0 ? field : prefix + delimiter + field;
    if (value instanceof Map) collectMapEntries(value, name, delimiter, result);
    else if (isRecord(value)) {
      const objectValues = new Map(Object.entries(value));
      collectMapEntries(objectValues, name, delimiter, result);
    } else result.set(name, value);
  }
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

function readBoolean(value: unknown, fallback: boolean): boolean {
  if (value === undefined) return fallback;
  if (typeof value === 'boolean') return value;
  if (typeof value === 'string' && /^(true|false)$/i.test(value.trim())) return value.trim().toLowerCase() === 'true';
  throw new ConnectDataError('replace.null.with.default must be true or false');
}

function isRecord(value: unknown): value is Readonly<Record<string, unknown>> {
  return typeof value === 'object' && value !== null && !Array.isArray(value) &&
    !(value instanceof Uint8Array) && !(value instanceof Date) && !(value instanceof Struct);
}
