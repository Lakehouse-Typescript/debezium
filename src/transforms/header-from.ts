import { ConnectDataError, Schema, Struct, type SchemaFieldDefinition, type SchemaOptions } from '../connect/data.js';
import type { ConnectRecord, RecordHeader } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';

export type HeaderFromTarget = 'key' | 'value';
export type HeaderFromOperation = 'copy' | 'move';

export class HeaderFrom<R extends ConnectRecord<R>> implements Transformation<R> {
  private fields: readonly string[] = Object.freeze([]);
  private headers: readonly string[] = Object.freeze([]);
  private operation: HeaderFromOperation = 'copy';
  private replaceNullWithDefault = true;
  private moveSchemas = new WeakMap<Schema, Schema>();

  constructor(
    private readonly target: HeaderFromTarget = 'value',
    config: Readonly<Record<string, unknown>> = {},
  ) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    this.fields = readRequiredList(config['fields'], 'fields');
    this.headers = readRequiredList(config['headers'], 'headers');
    if (this.fields.length !== this.headers.length) {
      throw new ConnectDataError('fields and headers must contain the same number of elements');
    }
    const operation = config['operation'];
    if (operation !== 'copy' && operation !== 'move') {
      throw new ConnectDataError('operation must be copy or move');
    }
    this.operation = operation;
    this.replaceNullWithDefault = readBoolean(config['replace.null.with.default'], true);
    this.moveSchemas = new WeakMap<Schema, Schema>();
  }

  apply(record: R): R {
    const schema = this.target === 'key' ? record.keySchema : record.valueSchema;
    const value = this.target === 'key' ? record.key : record.value;
    if (value === null) return record;

    let transformedSchema = schema;
    let transformedValue: unknown = value;
    const addedHeaders: RecordHeader[] = [];
    if (schema === null) {
      const result = moveOrCopySchemaless(value, this.fields, this.headers, this.operation);
      transformedValue = result.value;
      addedHeaders.push(...result.headers);
    } else if (schema.type === 'struct' && value instanceof Struct) {
      const result = moveOrCopyStruct(
        value,
        schema,
        this.fields,
        this.headers,
        this.operation,
        this.replaceNullWithDefault,
        this.moveSchemas,
      );
      transformedSchema = result.schema;
      transformedValue = result.value;
      addedHeaders.push(...result.headers);
    } else {
      throw new ConnectDataError('HeaderFrom ' + this.target + ' requires a map or struct');
    }

    const headers = [...record.headers, ...addedHeaders];
    if (this.target === 'key') {
      return record.newRecord(
        record.topic, record.kafkaPartition, transformedSchema, transformedValue,
        record.valueSchema, record.value, record.timestamp, headers,
      );
    }
    return record.newRecord(
      record.topic, record.kafkaPartition, record.keySchema, record.key,
      transformedSchema, transformedValue, record.timestamp, headers,
    );
  }

  close(): void {}
}

export class HeaderFromKey<R extends ConnectRecord<R>> extends HeaderFrom<R> {
  constructor(config: Readonly<Record<string, unknown>> = {}) {
    super('key', config);
  }
}

export class HeaderFromValue<R extends ConnectRecord<R>> extends HeaderFrom<R> {
  constructor(config: Readonly<Record<string, unknown>> = {}) {
    super('value', config);
  }
}

function moveOrCopyStruct(
  source: Struct,
  schema: Schema,
  fields: readonly string[],
  headerNames: readonly string[],
  operation: HeaderFromOperation,
  replaceNullWithDefault: boolean,
  schemaCache: WeakMap<Schema, Schema>,
): { schema: Schema; value: Struct; headers: readonly RecordHeader[] } {
  const valueFields = new Set(fields);
  for (const field of fields) {
    if (schema.field(field) === undefined) {
      throw new ConnectDataError('HeaderFrom field ' + field + ' does not exist in the record schema');
    }
  }

  let outputSchema = schema;
  let outputValue = source;
  if (operation === 'move') {
    outputSchema = schemaCache.get(schema) ?? createMoveSchema(schema, valueFields);
    schemaCache.set(schema, outputSchema);
    outputValue = new Struct(outputSchema);
    for (const field of outputSchema.fields) {
      const original = schema.field(field.name)!;
      outputValue.put(field.name, readStructField(source, original.name, original.schema, replaceNullWithDefault));
    }
  }

  const headers = fields.map((field, index): RecordHeader => {
    const definition = schema.field(field)!;
    return {
      key: headerNames[index]!,
      schema: definition.schema,
      value: readStructField(source, field, definition.schema, replaceNullWithDefault),
    };
  });
  return { schema: outputSchema, value: outputValue, headers };
}

function createMoveSchema(schema: Schema, movedFields: ReadonlySet<string>): Schema {
  const fields: SchemaFieldDefinition[] = schema.fields
    .filter((field) => !movedFields.has(field.name))
    .map((field) => ({ name: field.name, schema: field.schema }));
  return Schema.struct(fields, copySchemaOptions(schema));
}

function readStructField(source: Struct, name: string, schema: Schema, replaceNullWithDefault: boolean): unknown {
  const value = source.has(name) ? source.get(name) : null;
  return value === null && replaceNullWithDefault && schema.hasDefaultValue ? schema.defaultValue : value;
}

function moveOrCopySchemaless(
  value: unknown,
  fields: readonly string[],
  headerNames: readonly string[],
  operation: HeaderFromOperation,
): { value: unknown; headers: readonly RecordHeader[] } {
  if (value instanceof Map) {
    const result = new Map(value);
    const headers = fields.map((field, index): RecordHeader => {
      const member = value.get(field) ?? null;
      if (operation === 'move') result.delete(field);
      return { key: headerNames[index]!, value: member };
    });
    return { value: operation === 'move' ? result : value, headers };
  }
  if (!isRecord(value)) throw new ConnectDataError('HeaderFrom requires a schemaless map or object');
  const result: Record<string, unknown> = Object.assign(Object.create(null) as Record<string, unknown>, value);
  const headers = fields.map((field, index): RecordHeader => {
    const member = Object.hasOwn(value, field) ? value[field] ?? null : null;
    if (operation === 'move') delete result[field];
    return { key: headerNames[index]!, value: member };
  });
  return { value: operation === 'move' ? result : value, headers };
}

function readRequiredList(value: unknown, name: string): readonly string[] {
  const values = typeof value === 'string'
    ? value.split(',').map((item) => item.trim())
    : Array.isArray(value) && value.every((item) => typeof item === 'string')
      ? value.map((item) => item.trim())
      : null;
  if (values === null || values.length === 0 || values.some((item) => item.length === 0)) {
    throw new ConnectDataError(name + ' must be a non-empty list');
  }
  return Object.freeze(values);
}

function readBoolean(value: unknown, fallback: boolean): boolean {
  if (value === undefined) return fallback;
  if (typeof value === 'boolean') return value;
  if (typeof value === 'string' && /^(true|false)$/i.test(value.trim())) return value.trim().toLowerCase() === 'true';
  throw new ConnectDataError('replace.null.with.default must be true or false');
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

function isRecord(value: unknown): value is Readonly<Record<string, unknown>> {
  return typeof value === 'object' && value !== null && !Array.isArray(value) &&
    !(value instanceof Uint8Array) && !(value instanceof Date) && !(value instanceof Struct);
}
