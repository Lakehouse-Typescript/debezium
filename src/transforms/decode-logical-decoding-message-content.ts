/// <reference lib="esnext.disposable" preserve="true" />
import { ConnectDataError, Schema, Struct, type SchemaFieldDefinition } from '../connect/data.js';
import { JsonConverter } from '../connect/converter.js';
import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';

const MESSAGE_VALUE_SCHEMA = 'io.debezium.connector.postgresql.MessageValue';
const MESSAGE_FIELD = 'message';
const CONTENT_FIELD = 'content';
const AFTER_FIELD = 'after';
const OPERATION_FIELD = 'op';
const CREATE_OPERATION = 'c';
const INT32_MIN = -(1n << 31n);
const INT32_MAX = (1n << 31n) - 1n;

/** Decodes PostgreSQL logical decoding message content into the envelope's `after` struct. */
export class DecodeLogicalDecodingMessageContent<R extends ConnectRecord<R>> implements Transformation<R> {
  private fieldsNullInclude = false;
  private readonly json = new JsonConverter({ schemasEnable: false });

  constructor(config: Readonly<Record<string, unknown>> = {}) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    this.fieldsNullInclude = readBoolean(config['fields.null.include']);
  }

  apply(record: R): R {
    if (record.valueSchema?.name !== MESSAGE_VALUE_SCHEMA) return record;
    if (!(record.valueSchema.type === 'struct') || !(record.value instanceof Struct)) {
      throw new ConnectDataError('PostgreSQL logical decoding message must use a struct value schema and value');
    }
    const messageField = record.valueSchema.field(MESSAGE_FIELD);
    if (messageField?.schema.type !== 'struct') throw new ConnectDataError('Logical decoding message has no message struct');
    const message = record.value.get<unknown>(MESSAGE_FIELD);
    if (!(message instanceof Struct)) throw new ConnectDataError('Logical decoding message has no message struct value');
    const contentField = message.schema.field(CONTENT_FIELD);
    if (contentField?.schema.type !== 'bytes') {
      throw new ConnectDataError('The content of a logical decoding message must use a bytes schema');
    }
    const content = message.get<unknown>(CONTENT_FIELD);
    if (!(content instanceof Uint8Array)) throw new ConnectDataError('Logical decoding message content must be bytes');

    const parsed = this.json.toConnectData(record.topic ?? '', content).value;
    if (!isObject(parsed)) throw new ConnectDataError('Logical decoding message content must be a JSON object');
    const afterSchema = inferSchema(parsed, '', this.fieldsNullInclude);
    if (afterSchema === null || afterSchema.type !== 'struct') {
      throw new ConnectDataError('Logical decoding message content must produce a struct schema');
    }
    const after = toConnectStruct(parsed, afterSchema);
    const fields: SchemaFieldDefinition[] = [];
    for (const field of record.valueSchema.fields) {
      if (field.name !== MESSAGE_FIELD) fields.push({ name: field.name, schema: field.schema });
    }
    if (record.valueSchema.field(AFTER_FIELD) !== undefined) {
      throw new ConnectDataError(`Logical decoding message schema already contains ${AFTER_FIELD}`);
    }
    fields.push({ name: AFTER_FIELD, schema: afterSchema });
    const updatedSchema = Schema.struct(fields, {
      name: record.valueSchema.name + '.Envelope',
    });
    const updatedValue = new Struct(updatedSchema);
    for (const field of updatedSchema.fields) {
      if (field.name === AFTER_FIELD) updatedValue.put(AFTER_FIELD, after);
      else if (field.name === OPERATION_FIELD) updatedValue.put(OPERATION_FIELD, CREATE_OPERATION);
      else if (record.value.has(field.name)) {
        const value = record.value.get(field.name);
        if (value !== null) updatedValue.put(field.name, value);
        else if (field.schema.optional) updatedValue.put(field.name, null);
      }
    }
    return record.newRecord(record.topic, record.kafkaPartition, null, null, updatedSchema, updatedValue,
      record.timestamp, record.headers);
  }

  close(): void {
    this.json.close();
  }

  [Symbol.dispose](): void {
    this.close();
  }
}

function inferSchema(value: unknown, name: string, includeNullFields: boolean): Schema | null {
  if (value === null) return includeNullFields ? Schema.primitive('bytes', { optional: true }) : null;
  if (typeof value === 'string') return Schema.primitive('string', { optional: true });
  if (typeof value === 'boolean') return Schema.primitive('boolean', { optional: true });
  if (typeof value === 'bigint') {
    if (value >= INT32_MIN && value <= INT32_MAX) return Schema.primitive('int32', { optional: true });
    return Schema.primitive('int64', { optional: true });
  }
  if (typeof value === 'number') return Schema.primitive('float64', { optional: true });
  if (Array.isArray(value)) {
    if (value.length === 0) return null;
    let elementSchema: Schema | null = null;
    for (const member of value) {
      const candidate = inferSchema(member, isObject(member) ? name : '', includeNullFields);
      elementSchema = mergeSchema(elementSchema, candidate);
    }
    return elementSchema === null ? null : Schema.array(elementSchema, { optional: true });
  }
  if (!isObject(value)) throw new ConnectDataError(`Unsupported JSON value ${typeof value}`);
  const fields: SchemaFieldDefinition[] = [];
  for (const [fieldName, fieldValue] of Object.entries(value)) {
    const fieldSchema = inferSchema(fieldValue, name.length === 0 ? fieldName : `${name}.${fieldName}`, includeNullFields);
    if (fieldSchema !== null) fields.push({ name: fieldName, schema: fieldSchema });
  }
  return Schema.struct(fields, { optional: true, ...(name.length === 0 ? {} : { name }) });
}

function mergeSchema(left: Schema | null, right: Schema | null): Schema | null {
  if (left === null) return right;
  if (right === null || left.equals(right)) return left;
  if (left.type === 'bytes') return right;
  if (right.type === 'bytes') return left;
  if (left.type === 'array' && right.type === 'array') {
    const element = mergeSchema(left.valueSchema!, right.valueSchema!);
    return element === null ? null : Schema.array(element, { optional: true });
  }
  if (left.type !== 'struct' || right.type !== 'struct') {
    throw new ConnectDataError(`JSON array elements have conflicting types (${left.type} and ${right.type})`);
  }
  const fields = new Map<string, Schema>();
  for (const field of left.fields) fields.set(field.name, field.schema);
  for (const field of right.fields) {
    const previous = fields.get(field.name);
    if (previous === undefined) fields.set(field.name, field.schema);
    else {
      const merged = mergeSchema(previous, field.schema);
      if (merged === null) fields.delete(field.name);
      else fields.set(field.name, merged);
    }
  }
  const definitions = [...fields].map(([field, schema]) => ({ name: field, schema }));
  return Schema.struct(definitions, { optional: true, ...(left.name === undefined ? {} : { name: left.name }) });
}

function toConnectStruct(value: Readonly<Record<string, unknown>>, schema: Schema): Struct {
  const result = new Struct(schema);
  for (const field of schema.fields) {
    if (!Object.hasOwn(value, field.name)) continue;
    const raw = value[field.name];
    if (raw === null) {
      result.put(field.name, null);
    } else if (field.schema.type === 'struct') {
      if (!isObject(raw)) throw new ConnectDataError(`JSON field ${field.name} must be an object`);
      result.put(field.name, toConnectStruct(raw, field.schema));
    } else if (field.schema.type === 'array') {
      if (!Array.isArray(raw)) throw new ConnectDataError(`JSON field ${field.name} must be an array`);
      result.put(field.name, raw.map((member) => toConnectValue(member, field.schema.valueSchema!)));
    } else {
      result.put(field.name, toPrimitive(raw, field.schema));
    }
  }
  return result;
}

function toConnectValue(value: unknown, schema: Schema): unknown {
  if (value === null) return null;
  if (schema.type === 'struct') {
    if (!isObject(value)) throw new ConnectDataError('JSON array struct element must be an object');
    return toConnectStruct(value, schema);
  }
  if (schema.type === 'array') {
    if (!Array.isArray(value)) throw new ConnectDataError('Nested JSON array element must be an array');
    return value.map((member) => toConnectValue(member, schema.valueSchema!));
  }
  return toPrimitive(value, schema);
}

function toPrimitive(value: unknown, schema: Schema): unknown {
  if (schema.type === 'int32' && typeof value === 'bigint') return Number(value);
  if (schema.type === 'int64' && typeof value === 'number' && Number.isSafeInteger(value)) return BigInt(value);
  return value;
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value) && !(value instanceof Uint8Array);
}

function readBoolean(value: unknown): boolean {
  if (value === undefined || value === null) return false;
  if (typeof value === 'boolean') return value;
  if (typeof value === 'string' && /^(true|false)$/i.test(value)) return value.toLowerCase() === 'true';
  throw new ConnectDataError('fields.null.include must be true or false');
}
