import { ConnectDataError, Schema, Struct } from '../connect/data.js';
import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';

export type MaskFieldTarget = 'key' | 'value';

export class MaskField<R extends ConnectRecord<R>> implements Transformation<R> {
  private fields: ReadonlySet<string> = new Set();

  constructor(
    private readonly target: MaskFieldTarget = 'value',
    config: Readonly<Record<string, unknown>> = {},
  ) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    const raw = config['fields'];
    const fields = typeof raw === 'string'
      ? raw.split(',').map((field) => field.trim())
      : Array.isArray(raw) && raw.every((field) => typeof field === 'string')
        ? raw.map((field) => field.trim())
        : null;
    if (fields === null || fields.length === 0 || fields.some((field) => field.length === 0)) {
      throw new ConnectDataError('fields must be a non-empty list of field names');
    }
    this.fields = new Set(fields);
  }

  apply(record: R): R {
    const schema = this.target === 'key' ? record.keySchema : record.valueSchema;
    const value = this.target === 'key' ? record.key : record.value;
    if (value === null) return record;

    let transformedValue: unknown;
    if (schema === null) {
      transformedValue = maskSchemaless(value, this.fields);
    } else if (schema.type === 'struct' && value instanceof Struct) {
      transformedValue = maskStruct(value, schema, this.fields);
    } else {
      throw new ConnectDataError('MaskField ' + this.target + ' requires a map or struct');
    }

    if (this.target === 'key') {
      return record.newRecord(
        record.topic, record.kafkaPartition, record.keySchema, transformedValue,
        record.valueSchema, record.value, record.timestamp, record.headers,
      );
    }
    return record.newRecord(
      record.topic, record.kafkaPartition, record.keySchema, record.key,
      record.valueSchema, transformedValue, record.timestamp, record.headers,
    );
  }

  close(): void {}
}

export class MaskFieldKey<R extends ConnectRecord<R>> extends MaskField<R> {
  constructor(config: Readonly<Record<string, unknown>> = {}) {
    super('key', config);
  }
}

export class MaskFieldValue<R extends ConnectRecord<R>> extends MaskField<R> {
  constructor(config: Readonly<Record<string, unknown>> = {}) {
    super('value', config);
  }
}

function maskStruct(source: Struct, schema: Schema, fields: ReadonlySet<string>): Struct {
  for (const name of fields) {
    if (schema.field(name) === undefined) throw new ConnectDataError('MaskField field ' + name + ' does not exist in the record schema');
  }
  const result = new Struct(schema);
  for (const field of schema.fields) {
    const value = source.has(field.name)
      ? source.get(field.name)
      : field.schema.hasDefaultValue ? field.schema.defaultValue : null;
    result.put(field.name, fields.has(field.name) ? maskSchemaValue(field.schema) : value);
  }
  return result;
}

function maskSchemaValue(schema: Schema): unknown {
  switch (schema.type) {
    case 'int8':
    case 'int16':
    case 'int32':
    case 'float32':
    case 'float64': return 0;
    case 'int64': return 0n;
    case 'boolean': return false;
    case 'string': return '';
    case 'bytes': return new Uint8Array();
    case 'array': return [];
    case 'map': return new Map();
    case 'struct':
      if (schema.optional) return null;
      return maskEntireStruct(schema);
  }
}

function maskEntireStruct(schema: Schema): Struct {
  const value = new Struct(schema);
  for (const field of schema.fields) value.put(field.name, maskSchemaValue(field.schema));
  return value;
}

function maskSchemaless(value: unknown, fields: ReadonlySet<string>): unknown {
  if (value instanceof Map) {
    const result = new Map(value);
    for (const field of fields) {
      if (value.has(field)) result.set(field, maskUntypedValue(value.get(field)));
    }
    return result;
  }
  if (!isRecord(value)) throw new ConnectDataError('MaskField requires a schemaless map or object');
  const result: Record<string, unknown> = Object.assign(Object.create(null) as Record<string, unknown>, value);
  for (const field of fields) {
    if (Object.hasOwn(value, field)) result[field] = maskUntypedValue(value[field]);
  }
  return result;
}

function maskUntypedValue(value: unknown): unknown {
  if (value === null) return null;
  if (typeof value === 'boolean') return false;
  if (typeof value === 'number') return 0;
  if (typeof value === 'bigint') return 0n;
  if (typeof value === 'string') return '';
  if (value instanceof Uint8Array) return new Uint8Array();
  if (Array.isArray(value)) return [];
  if (value instanceof Map) return new Map();
  if (isRecord(value)) return Object.create(null) as Record<string, never>;
  throw new ConnectDataError('MaskField cannot mask this schemaless value');
}

function isRecord(value: unknown): value is Readonly<Record<string, unknown>> {
  return typeof value === 'object' && value !== null && !Array.isArray(value) &&
    !(value instanceof Uint8Array) && !(value instanceof Date) && !(value instanceof Struct);
}
