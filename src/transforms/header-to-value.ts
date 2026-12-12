import { ConnectDataError, Schema, Struct, type SchemaFieldDefinition, type SchemaOptions } from '../connect/data.js';
import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';

export type HeaderToValueOperation = 'move' | 'copy';

interface HeaderValueEntry {
  readonly path: readonly string[];
  readonly schema: Schema;
  readonly value: unknown;
}

export class HeaderToValue<R extends ConnectRecord<R>> implements Transformation<R> {
  private headers: readonly string[] = Object.freeze([]);
  private fields: readonly (readonly string[])[] = Object.freeze([]);
  private operation: HeaderToValueOperation = 'copy';

  constructor(config: Readonly<Record<string, unknown>> = {}) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    const headers = readConfigList(config['headers'], 'headers');
    const fields = readConfigList(config['fields'], 'fields');
    if (headers.length !== fields.length) {
      throw new ConnectDataError('headers and fields must contain the same number of elements');
    }
    const operation = config['operation'];
    if (operation !== 'copy' && operation !== 'move') {
      throw new ConnectDataError('operation must be copy or move');
    }
    this.headers = headers;
    this.fields = Object.freeze(fields.map((field) => Object.freeze(field.split('.'))));
    this.operation = operation;
  }

  apply(record: R): R {
    if (record.value === null) return record;
    if (!(record.value instanceof Struct) || record.valueSchema === null) {
      throw new ConnectDataError('HeaderToValue requires a schema-aware struct value');
    }

    const entries: HeaderValueEntry[] = [];
    this.headers.forEach((headerName, index) => {
      for (const header of record.headers) {
        if (header.key !== headerName) continue;
        if (header.schema === null || header.schema === undefined) {
          throw new ConnectDataError(`Header ${headerName} requires a schema before it can be added to the value`);
        }
        entries.push({ path: this.fields[index]!, schema: header.schema, value: header.value ?? null });
      }
    });
    if (entries.length === 0) return record;

    let valueSchema = record.valueSchema;
    for (const entry of entries) valueSchema = addPathField(valueSchema, entry.path, entry.schema);
    const value = copyStruct(record.value, valueSchema);
    for (const entry of entries) setPathValue(value, entry.path, entry.value);
    const namesToMove = new Set(this.headers);
    const headers = this.operation === 'move'
      ? Object.freeze(record.headers.filter((header) => !namesToMove.has(header.key)))
      : record.headers;

    return record.newRecord(
      record.topic,
      record.kafkaPartition,
      record.keySchema,
      record.key,
      valueSchema,
      value,
      record.timestamp,
      headers,
    );
  }

  close(): void {}
}

function readConfigList(value: unknown, name: string): readonly string[] {
  const list = typeof value === 'string'
    ? value.split(',').map((item) => item.trim())
    : Array.isArray(value) && value.every((item) => typeof item === 'string')
      ? value.map((item) => item.trim())
      : null;
  if (list === null || list.length === 0 || list.some((item) => item.length === 0 || /\s/.test(item))) {
    throw new ConnectDataError(`${name} must contain non-empty values without spaces`);
  }
  if (name === 'fields' && list.some((item) => item.split('.').some((segment) => segment.length === 0))) {
    throw new ConnectDataError('fields must contain valid field paths');
  }
  return Object.freeze([...list]);
}

function addPathField(schema: Schema, path: readonly string[], fieldSchema: Schema): Schema {
  if (schema.type !== 'struct') throw new ConnectDataError('Nested HeaderToValue fields require struct schemas');
  const [name, ...remaining] = path;
  if (name === undefined) throw new ConnectDataError('HeaderToValue field path cannot be empty');
  const existing = schema.field(name);
  let updatedSchema: Schema;
  let fields: SchemaFieldDefinition[];
  if (remaining.length === 0) {
    if (existing !== undefined) return schema;
    fields = schema.fields.map((field) => ({ name: field.name, schema: field.schema }));
    fields.push({ name, schema: fieldSchema });
    updatedSchema = Schema.struct(fields, copySchemaOptions(schema));
  } else {
    const childSchema = existing?.schema ?? Schema.struct([], { optional: true });
    if (childSchema.type !== 'struct') {
      throw new ConnectDataError(`Field ${name} is not a struct and cannot contain a nested header field`);
    }
    const updatedChild = addPathField(childSchema, remaining, fieldSchema);
    fields = schema.fields.map((field) => ({
      name: field.name,
      schema: field.name === name ? updatedChild : field.schema,
    }));
    if (existing === undefined) fields.push({ name, schema: updatedChild });
    updatedSchema = Schema.struct(fields, copySchemaOptions(schema));
  }
  return updatedSchema;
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

function copyStruct(source: Struct, targetSchema: Schema): Struct {
  const target = new Struct(targetSchema);
  for (const field of source.schema.fields) {
    if (!source.has(field.name)) continue;
    const targetField = targetSchema.field(field.name);
    if (targetField === undefined) continue;
    let value = source.get(field.name);
    if (value instanceof Struct && targetField.schema.type === 'struct' && !value.schema.equals(targetField.schema)) {
      value = copyStruct(value, targetField.schema);
    }
    target.put(field.name, value);
  }
  return target;
}

function setPathValue(target: Struct, path: readonly string[], value: unknown): void {
  const [name, ...remaining] = path;
  if (name === undefined) throw new ConnectDataError('HeaderToValue field path cannot be empty');
  if (remaining.length === 0) {
    target.put(name, value);
    return;
  }
  const field = target.schema.field(name);
  if (field === undefined || field.schema.type !== 'struct') {
    throw new ConnectDataError(`HeaderToValue path ${path.join('.')} requires a struct at ${name}`);
  }
  const existing = target.has(name) ? target.get(name) : null;
  const child = existing instanceof Struct ? existing : new Struct(field.schema);
  setPathValue(child, remaining, value);
  target.put(name, child);
}
