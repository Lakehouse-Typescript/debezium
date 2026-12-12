import { ConnectDataError, Schema, Struct, type SchemaFieldDefinition, type SchemaOptions } from '../connect/data.js';
import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';

export type ReplaceFieldTarget = 'key' | 'value';

export class ReplaceField<R extends ConnectRecord<R>> implements Transformation<R> {
  private include: ReadonlySet<string> = new Set();
  private exclude: ReadonlySet<string> = new Set();
  private renames: ReadonlyMap<string, string> = new Map();

  constructor(
    private readonly target: ReplaceFieldTarget = 'value',
    config: Readonly<Record<string, unknown>> = {},
  ) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    const include = readList(config, 'include', 'whitelist');
    const exclude = readList(config, 'exclude', 'blacklist');
    if (include.length > 0 && exclude.length > 0) {
      throw new ConnectDataError('include and exclude cannot both contain fields');
    }
    this.include = new Set(include);
    this.exclude = new Set(exclude);
    this.renames = readRenames(config['renames']);
  }

  apply(record: R): R {
    const schema = this.target === 'key' ? record.keySchema : record.valueSchema;
    const value = this.target === 'key' ? record.key : record.value;
    if (value === null) return record;

    let transformedSchema = schema;
    let transformedValue: unknown;
    if (schema === null) {
      transformedValue = transformSchemaless(value, this.include, this.exclude, this.renames);
    } else if (schema.type === 'struct' && value instanceof Struct) {
      const transformed = transformStruct(value, schema, this.include, this.exclude, this.renames);
      transformedSchema = transformed.schema;
      transformedValue = transformed.value;
    } else {
      throw new ConnectDataError(`ReplaceField ${this.target} requires a map or struct`);
    }

    if (this.target === 'key') {
      return record.newRecord(
        record.topic,
        record.kafkaPartition,
        transformedSchema,
        transformedValue,
        record.valueSchema,
        record.value,
        record.timestamp,
        record.headers,
      );
    }
    return record.newRecord(
      record.topic,
      record.kafkaPartition,
      record.keySchema,
      record.key,
      transformedSchema,
      transformedValue,
      record.timestamp,
      record.headers,
    );
  }

  close(): void {}
}

export class ReplaceFieldKey<R extends ConnectRecord<R>> extends ReplaceField<R> {
  constructor(config: Readonly<Record<string, unknown>> = {}) {
    super('key', config);
  }
}

export class ReplaceFieldValue<R extends ConnectRecord<R>> extends ReplaceField<R> {
  constructor(config: Readonly<Record<string, unknown>> = {}) {
    super('value', config);
  }
}

function transformStruct(
  source: Struct,
  schema: Schema,
  include: ReadonlySet<string>,
  exclude: ReadonlySet<string>,
  renames: ReadonlyMap<string, string>,
): { schema: Schema; value: Struct } {
  const definitions: SchemaFieldDefinition[] = [];
  const values = new Map<string, unknown>();
  for (const field of schema.fields) {
    if (!included(field.name, include, exclude)) continue;
    const name = renames.get(field.name) ?? field.name;
    definitions.push({ name, schema: field.schema });
    values.set(name, source.has(field.name)
      ? source.get(field.name)
      : field.schema.hasDefaultValue ? field.schema.defaultValue : null);
  }

  const transformedSchema = Schema.struct(definitions, copySchemaOptions(schema));
  const transformedValue = new Struct(transformedSchema);
  for (const field of transformedSchema.fields) transformedValue.put(field.name, values.get(field.name));
  return { schema: transformedSchema, value: transformedValue };
}

function transformSchemaless(
  value: unknown,
  include: ReadonlySet<string>,
  exclude: ReadonlySet<string>,
  renames: ReadonlyMap<string, string>,
): unknown {
  if (value instanceof Map) {
    const transformed = new Map<unknown, unknown>();
    for (const [key, member] of value) {
      if (typeof key !== 'string' || !included(key, include, exclude)) {
        if (typeof key !== 'string') transformed.set(key, member);
        continue;
      }
      transformed.set(renames.get(key) ?? key, member);
    }
    return transformed;
  }
  if (!isRecord(value)) throw new ConnectDataError(`ReplaceField expected a schemaless ${typeof value} map`);
  const transformed: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
  for (const [key, member] of Object.entries(value)) {
    if (!included(key, include, exclude)) continue;
    transformed[renames.get(key) ?? key] = member;
  }
  return transformed;
}

function included(name: string, include: ReadonlySet<string>, exclude: ReadonlySet<string>): boolean {
  if (include.size > 0) return include.has(name);
  return !exclude.has(name);
}

function readList(config: Readonly<Record<string, unknown>>, name: string, legacyName: string): readonly string[] {
  const raw = Object.hasOwn(config, name) ? config[name] : config[legacyName];
  if (raw === undefined || raw === null) return Object.freeze([]);
  const values = typeof raw === 'string'
    ? raw.split(',').map((item) => item.trim())
    : Array.isArray(raw) && raw.every((item) => typeof item === 'string')
      ? raw.map((item) => item.trim())
      : null;
  if (values === null || values.some((item) => item.length === 0)) {
    throw new ConnectDataError(`${name} must be a comma-separated list of non-empty field names`);
  }
  return Object.freeze([...new Set(values)]);
}

function readRenames(raw: unknown): ReadonlyMap<string, string> {
  if (raw === undefined || raw === null || raw === '') return new Map();
  const entries = typeof raw === 'string'
    ? raw.split(',').map((item) => item.trim())
    : Array.isArray(raw) && raw.every((item) => typeof item === 'string')
      ? raw.map((item) => item.trim())
      : null;
  if (entries === null || entries.some((item) => item.length === 0)) {
    throw new ConnectDataError('renames must be a comma-separated list of field:newName entries');
  }
  const renames = new Map<string, string>();
  const targets = new Set<string>();
  for (const entry of entries) {
    const separator = entry.indexOf(':');
    const source = entry.slice(0, separator).trim();
    const target = entry.slice(separator + 1).trim();
    if (separator < 1 || target.length === 0) {
      throw new ConnectDataError(`Invalid field rename ${JSON.stringify(entry)}`);
    }
    if (renames.has(source)) throw new ConnectDataError(`Field ${source} is renamed more than once`);
    if (targets.has(target)) throw new ConnectDataError(`More than one field is renamed to ${target}`);
    renames.set(source, target);
    targets.add(target);
  }
  return renames;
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
