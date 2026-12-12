import { ConnectDataError, Schema, Struct, type SchemaFieldDefinition, type SchemaOptions } from '../connect/data.js';
import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';

const DOUBLE_VECTOR = 'io.debezium.data.DoubleVector';
const FLOAT_VECTOR = 'io.debezium.data.FloatVector';
const SPARSE_DOUBLE_VECTOR = 'io.debezium.data.SparseDoubleVector';
const JSON_LOGICAL_NAME = 'io.debezium.data.Json';

/** Converts Debezium vector logical fields in record values to JSON strings. */
export class VectorToJsonConverter<R extends ConnectRecord<R>> implements Transformation<R> {
  configure(_config: Readonly<Record<string, unknown>>): void {}

  apply(record: R): R {
    if (record.value === null) return record;
    if (!(record.value instanceof Struct) || record.valueSchema === null) {
      throw new ConnectDataError('VectorToJsonConverter requires a schema-aware struct value');
    }

    const transformed = transformStruct(record.value, record.valueSchema);
    return record.newRecord(
      record.topic,
      record.kafkaPartition,
      record.keySchema,
      record.key,
      transformed.schema,
      transformed.value,
      record.timestamp,
      record.headers,
    );
  }

  close(): void {}
}

function transformStruct(source: Struct | null, schema: Schema): { schema: Schema; value: Struct | null } {
  if (schema.type !== 'struct') throw new ConnectDataError('VectorToJsonConverter requires struct schemas');

  const fields: SchemaFieldDefinition[] = [];
  const values = new Map<string, unknown>();
  for (const field of schema.fields) {
    const value = source === null
      ? null
      : source.has(field.name)
        ? source.get(field.name)
        : field.schema.hasDefaultValue ? field.schema.defaultValue : null;
    const logicalName = field.schema.name;

    if (logicalName === DOUBLE_VECTOR || logicalName === FLOAT_VECTOR) {
      fields.push({ name: field.name, schema: jsonSchema(field.schema) });
      values.set(field.name, vectorToJson(value));
    } else if (logicalName === SPARSE_DOUBLE_VECTOR) {
      fields.push({ name: field.name, schema: jsonSchema(field.schema) });
      values.set(field.name, sparseVectorToJson(value));
    } else if (field.schema.type === 'struct') {
      const nested = transformStruct(value === null ? null : requireStruct(value, field.name), field.schema);
      fields.push({ name: field.name, schema: nested.schema });
      values.set(field.name, nested.value);
    } else {
      fields.push({ name: field.name, schema: field.schema });
      values.set(field.name, value);
    }
  }

  const transformedSchema = Schema.struct(fields, copySchemaOptions(schema));
  if (source === null) return { schema: transformedSchema, value: null };
  const transformedValue = new Struct(transformedSchema);
  for (const field of transformedSchema.fields) transformedValue.put(field.name, values.get(field.name));
  return { schema: transformedSchema, value: transformedValue };
}

function jsonSchema(schema: Schema): Schema {
  return Schema.primitive('string', {
    name: JSON_LOGICAL_NAME,
    version: 1,
    optional: schema.optional,
  });
}

function vectorToJson(value: unknown): string | null {
  if (value === null) return null;
  if (!Array.isArray(value)) throw new ConnectDataError('VectorToJsonConverter expected a vector array');
  return `{ "values": [${value.map(formatValue).join(', ')}] }`;
}

function sparseVectorToJson(value: unknown): string | null {
  if (value === null) return null;
  const sparse = requireStruct(value, 'sparse vector');
  const dimensions = sparse.get<unknown>('dimensions');
  const vector = sparse.get<unknown>('vector');
  if (typeof dimensions !== 'number' || !(vector instanceof Map)) {
    throw new ConnectDataError('VectorToJsonConverter expected sparse vector dimensions and map fields');
  }
  const sortedEntries = [...vector.entries()].sort(([left], [right]) => Number(left) - Number(right));
  const jsonEntries = sortedEntries.map(([key, member]) => `${JSON.stringify(String(key))}: ${formatValue(member)}`);
  return `{ "dimensions": ${dimensions}, "vector": { ${jsonEntries.join(', ')} } }`;
}

function formatValue(value: unknown): string {
  if (value === null) return 'null';
  if (typeof value === 'number' || typeof value === 'boolean') return String(value);
  if (typeof value === 'string') return value;
  throw new ConnectDataError(`VectorToJsonConverter cannot encode ${typeof value} vector elements`);
}

function requireStruct(value: unknown, name: string): Struct {
  if (!(value instanceof Struct)) throw new ConnectDataError(`VectorToJsonConverter expected ${name} to be a struct`);
  return value;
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
