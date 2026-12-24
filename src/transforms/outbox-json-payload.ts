import { ConnectDataError, Schema, Struct, type SchemaFieldDefinition } from '../connect/data.js';

export interface JsonPayloadOptions {
  readonly nullBehavior: 'ignore' | 'optional_bytes';
  readonly emptyArrayBehavior: 'ignore' | 'optional_string';
}

// Placeholders for members of unknown type. Any known type replaces them when array elements are merged.
const NULL_SCHEMA = Schema.primitive('bytes', { optional: true });
const EMPTY_ARRAY_MEMBER_SCHEMA = Schema.primitive('string', { optional: true });
const INT32_SCHEMA = Schema.primitive('int32', { optional: true });
const INT64_SCHEMA = Schema.primitive('int64', { optional: true });
const FLOAT64_SCHEMA = Schema.primitive('float64', { optional: true });
const BOOLEAN_SCHEMA = Schema.primitive('boolean', { optional: true });
const STRING_SCHEMA = Schema.primitive('string', { optional: true });

const { parse: parseJson } = JSON as unknown as {
  readonly parse: (text: string, reviver: (key: string, value: unknown, context: { readonly source?: string }) => unknown) => unknown;
};

/** Expands a JSON object into a struct. Returns null when Debezium would keep the original text. */
export function expandJsonPayload(text: string, options: JsonPayloadOptions): { readonly schema: Schema; readonly value: Struct } | null {
  if (!text.startsWith('{')) return null;
  try {
    // Integers keep every digit, and 1.0 stays distinguishable from 1.
    const json = parseJson(text, (_key, value, context) => typeof value === 'number' && /^-?\d+$/.test(context.source ?? '')
      ? BigInt(context.source!)
      : value);
    const schema = inferSchema(json, 'payload', options)!;
    return { schema, value: convertValue(json, schema) as Struct };
  } catch (error) {
    if (error instanceof SyntaxError || error instanceof ConnectDataError) return null;
    throw error;
  }
}

function inferSchema(value: unknown, name: string | null, options: JsonPayloadOptions): Schema | null {
  if (value === null) return options.nullBehavior === 'ignore' ? null : NULL_SCHEMA;
  switch (typeof value) {
    case 'string': return STRING_SCHEMA;
    case 'boolean': return BOOLEAN_SCHEMA;
    case 'number':
      if (!Number.isFinite(value)) throw new ConnectDataError('Number is outside the FLOAT64 range');
      return FLOAT64_SCHEMA;
    case 'bigint':
      if (BigInt.asIntN(32, value) === value) return INT32_SCHEMA;
      if (BigInt.asIntN(64, value) === value) return INT64_SCHEMA;
      throw new ConnectDataError(`Integer ${value} is outside the INT64 range`);
  }
  if (Array.isArray(value)) {
    if (value.length === 0) {
      return options.emptyArrayBehavior === 'ignore' ? null : Schema.array(EMPTY_ARRAY_MEMBER_SCHEMA, { optional: true });
    }
    let member: Schema | null = null;
    for (const element of value) {
      const schema = inferSchema(element, Array.isArray(element) ? null : name, options);
      if (schema !== null) member = member === null ? schema : mergeSchemas(member, schema);
    }
    if (member === null) throw new ConnectDataError('Array has no element with a known type');
    return Schema.array(member, { optional: true });
  }
  const fields: SchemaFieldDefinition[] = [];
  for (const [key, member] of Object.entries(value as Record<string, unknown>)) {
    const schema = inferSchema(member, name === null ? null : `${name}.${key}`, options);
    if (schema !== null) fields.push({ name: key, schema });
  }
  return Schema.struct(fields, { optional: true, ...(name === null ? {} : { name }) });
}

function mergeSchemas(left: Schema, right: Schema): Schema {
  if (left === right || right === NULL_SCHEMA || right === EMPTY_ARRAY_MEMBER_SCHEMA) return left;
  if (left === NULL_SCHEMA || left === EMPTY_ARRAY_MEMBER_SCHEMA) return right;
  if (left.type === 'array' && right.type === 'array') {
    return Schema.array(mergeSchemas(left.valueSchema!, right.valueSchema!), { optional: true });
  }
  if (left.type !== 'struct' || right.type !== 'struct') {
    throw new ConnectDataError(`Array mixes ${left.type} and ${right.type} elements`);
  }
  const fields = new Map(left.fields.map((field) => [field.name, field.schema]));
  for (const field of right.fields) {
    const existing = fields.get(field.name);
    fields.set(field.name, existing === undefined ? field.schema : mergeSchemas(existing, field.schema));
  }
  return Schema.struct([...fields].map(([name, schema]) => ({ name, schema })), {
    optional: true,
    ...(left.name === undefined ? {} : { name: left.name }),
  });
}

function convertValue(value: unknown, schema: Schema): unknown {
  if (value === null) return null;
  if (schema.type === 'array') return (value as unknown[]).map((member) => convertValue(member, schema.valueSchema!));
  if (schema.type === 'struct') {
    const source = value as Readonly<Record<string, unknown>>;
    const result = new Struct(schema);
    for (const field of schema.fields) {
      if (Object.hasOwn(source, field.name)) result.put(field.name, convertValue(source[field.name], field.schema));
    }
    return result;
  }
  return schema.type === 'int32' ? Number(value) : value;
}
