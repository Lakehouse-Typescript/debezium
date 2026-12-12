import { Buffer } from 'node:buffer';
import { ConnectDataError, Schema, Struct, type SchemaFieldDefinition, type SchemaOptions, type SchemaType } from '../connect/data.js';
import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';

export type CastTarget = Exclude<SchemaType, 'array' | 'map' | 'struct'>;
export type CastRecordTarget = 'key' | 'value';

export class Cast<R extends ConnectRecord<R>> implements Transformation<R> {
  private primitiveType: CastTarget | null = null;
  private fieldTypes: ReadonlyMap<string, CastTarget> = new Map();

  constructor(
    private readonly target: CastRecordTarget = 'value',
    config: Readonly<Record<string, unknown>> = {},
  ) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    const spec = readConfigList(config['spec']);
    if (spec.length === 0) throw new ConnectDataError('spec must describe a primitive cast or field:type casts');
    const fields = new Map<string, CastTarget>();
    let primitive: CastTarget | null = null;
    for (const item of spec) {
      const separator = item.lastIndexOf(':');
      if (separator < 0) {
        if (primitive !== null || fields.size > 0 || spec.length !== 1) {
          throw new ConnectDataError('A primitive cast type cannot be combined with field casts');
        }
        primitive = readCastType(item);
        continue;
      }
      const field = item.slice(0, separator).trim();
      const type = item.slice(separator + 1).trim();
      if (field.length === 0) throw new ConnectDataError('Cast field names must be non-empty');
      if (fields.has(field)) throw new ConnectDataError('Cast field ' + field + ' is configured more than once');
      fields.set(field, readCastType(type));
    }
    this.primitiveType = primitive;
    this.fieldTypes = fields;
  }

  apply(record: R): R {
    const schema = this.target === 'key' ? record.keySchema : record.valueSchema;
    const value = this.target === 'key' ? record.key : record.value;
    if (value === null) return record;

    let transformedSchema = schema;
    let transformedValue: unknown;
    if (schema === null) {
      if (this.primitiveType === null) transformedValue = castSchemalessFields(value, this.fieldTypes);
      else {
        assertPrimitive(value);
        transformedValue = castValue(value, this.primitiveType);
      }
    } else if (schema.type === 'struct' && value instanceof Struct && this.primitiveType === null) {
      const transformed = castStruct(value, schema, this.fieldTypes);
      transformedSchema = transformed.schema;
      transformedValue = transformed.value;
    } else if (isCastTarget(schema.type) && this.primitiveType !== null) {
      transformedSchema = castSchema(this.primitiveType, schema.optional);
      transformedValue = castValue(value, this.primitiveType);
    } else {
      throw new ConnectDataError('Cast ' + this.target + ' does not match the configured spec');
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

export class CastKey<R extends ConnectRecord<R>> extends Cast<R> {
  constructor(config: Readonly<Record<string, unknown>> = {}) {
    super('key', config);
  }
}

export class CastValue<R extends ConnectRecord<R>> extends Cast<R> {
  constructor(config: Readonly<Record<string, unknown>> = {}) {
    super('value', config);
  }
}

function castStruct(
  source: Struct,
  schema: Schema,
  fieldTypes: ReadonlyMap<string, CastTarget>,
): { schema: Schema; value: Struct } {
  const definitions: SchemaFieldDefinition[] = [];
  const values = new Map<string, unknown>();
  for (const field of schema.fields) {
    const type = fieldTypes.get(field.name);
    const value = source.has(field.name)
      ? source.get(field.name)
      : field.schema.hasDefaultValue ? field.schema.defaultValue : null;
    if (type === undefined) {
      definitions.push({ name: field.name, schema: field.schema });
      values.set(field.name, value);
    } else {
      definitions.push({ name: field.name, schema: castSchema(type, field.schema.optional) });
      values.set(field.name, value === null ? null : castValue(value, type));
    }
  }
  for (const name of fieldTypes.keys()) {
    if (schema.field(name) === undefined) throw new ConnectDataError('Cast field ' + name + ' does not exist in the record schema');
  }
  const transformedSchema = Schema.struct(definitions, copySchemaOptions(schema));
  const transformedValue = new Struct(transformedSchema);
  for (const field of transformedSchema.fields) transformedValue.put(field.name, values.get(field.name));
  return { schema: transformedSchema, value: transformedValue };
}

function castSchemalessFields(value: unknown, fieldTypes: ReadonlyMap<string, CastTarget>): unknown {
  if (value instanceof Map) {
    const result = new Map(value);
    for (const [field, type] of fieldTypes) {
      if (!value.has(field)) continue;
      const member = value.get(field);
      result.set(field, member === null ? null : castValue(member, type));
    }
    return result;
  }
  if (!isRecord(value)) throw new ConnectDataError('Cast field specs require a schemaless map or struct');
  const result: Record<string, unknown> = Object.assign(Object.create(null) as Record<string, unknown>, value);
  for (const [field, type] of fieldTypes) {
    if (!Object.hasOwn(value, field)) continue;
    const member = value[field];
    result[field] = member === null ? null : castValue(member, type);
  }
  return result;
}

function castSchema(type: CastTarget, optional: boolean): Schema {
  return Schema.primitive(type, { optional });
}

function castValue(value: unknown, target: CastTarget): unknown {
  switch (target) {
    case 'string':
      return value instanceof Uint8Array ? Buffer.from(value).toString('utf8') : String(value);
    case 'bytes':
      return value instanceof Uint8Array ? Buffer.from(value) : Buffer.from(String(value), 'utf8');
    case 'boolean':
      if (typeof value === 'boolean') return value;
      if (typeof value === 'string') {
        if (/^true$/i.test(value.trim())) return true;
        if (/^false$/i.test(value.trim())) return false;
      }
      if (value === 0 || value === 0n) return false;
      if (value === 1 || value === 1n) return true;
      throw new ConnectDataError('Cannot cast ' + displayValue(value) + ' to boolean');
    case 'int8': return castInteger(value, -128n, 127n, 'int8');
    case 'int16': return castInteger(value, -32768n, 32767n, 'int16');
    case 'int32': return castInteger(value, -2147483648n, 2147483647n, 'int32');
    case 'int64': return castInteger(value, -(1n << 63n), (1n << 63n) - 1n, 'int64');
    case 'float32': return Math.fround(castFloat(value, 'float32'));
    case 'float64': return castFloat(value, 'float64');
  }
}

function castInteger(value: unknown, minimum: bigint, maximum: bigint, type: CastTarget): number | bigint {
  let integer: bigint;
  if (typeof value === 'bigint') integer = value;
  else if (typeof value === 'number' && Number.isSafeInteger(Math.trunc(value))) integer = BigInt(Math.trunc(value));
  else if (typeof value === 'string' && /^[-+]?\d+$/.test(value.trim())) integer = BigInt(value.trim());
  else throw new ConnectDataError('Cannot cast ' + displayValue(value) + ' to ' + type);
  if (integer < minimum || integer > maximum) throw new ConnectDataError('Value ' + integer + ' is outside the ' + type + ' range');
  return type === 'int64' ? integer : Number(integer);
}

function castFloat(value: unknown, type: string): number {
  if (typeof value === 'number') return value;
  if (typeof value === 'bigint') return Number(value);
  if (typeof value === 'string' && value.trim().length > 0) {
    const parsed = Number(value.trim());
    if (!Number.isNaN(parsed)) return parsed;
  }
  if (typeof value === 'boolean') return value ? 1 : 0;
  throw new ConnectDataError('Cannot cast ' + displayValue(value) + ' to ' + type);
}

function readConfigList(value: unknown): readonly string[] {
  const values = typeof value === 'string'
    ? value.split(',').map((item) => item.trim())
    : Array.isArray(value) && value.every((item) => typeof item === 'string')
      ? value.map((item) => item.trim())
      : null;
  if (values === null || values.length === 0 || values.some((item) => item.length === 0)) {
    throw new ConnectDataError('spec must be a non-empty string or list');
  }
  return values;
}

function readCastType(value: string): CastTarget {
  const type = value.toLowerCase();
  if (['int8', 'int16', 'int32', 'int64', 'float32', 'float64', 'boolean', 'string', 'bytes'].includes(type)) {
    return type as CastTarget;
  }
  throw new ConnectDataError('Unsupported Cast target type ' + value);
}

function isCastTarget(type: SchemaType): type is CastTarget {
  return type !== 'array' && type !== 'map' && type !== 'struct';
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

function displayValue(value: unknown): string {
  if (typeof value === 'string') return JSON.stringify(value);
  if (typeof value === 'bigint') return value.toString();
  if (value === null) return 'null';
  return typeof value;
}

function assertPrimitive(value: unknown): void {
  if (typeof value === 'object' && value !== null) {
    throw new ConnectDataError('Cast primitive specs cannot be applied to object values');
  }
}

function isRecord(value: unknown): value is Readonly<Record<string, unknown>> {
  return typeof value === 'object' && value !== null && !Array.isArray(value) &&
    !(value instanceof Uint8Array) && !(value instanceof Date) && !(value instanceof Struct);
}
