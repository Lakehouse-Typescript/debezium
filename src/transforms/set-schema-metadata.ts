import { ConnectDataError, Schema, Struct, type SchemaOptions } from '../connect/data.js';
import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';

export type SetSchemaMetadataTarget = 'key' | 'value';

export class SetSchemaMetadata<R extends ConnectRecord<R>> implements Transformation<R> {
  private name: string | undefined;
  private version: number | undefined;

  constructor(
    private readonly target: SetSchemaMetadataTarget = 'value',
    config: Readonly<Record<string, unknown>> = {},
  ) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    const name = config['schema.name'];
    if (name !== undefined && name !== null && typeof name !== 'string') {
      throw new ConnectDataError('schema.name must be a string');
    }
    const version = config['schema.version'];
    let parsedVersion: number | undefined;
    if (version !== undefined && version !== null) {
      parsedVersion = typeof version === 'number' ? version : typeof version === 'string' && /^[-+]?\d+$/.test(version.trim())
        ? Number(version.trim())
        : Number.NaN;
      if (!Number.isSafeInteger(parsedVersion)) throw new ConnectDataError('schema.version must be a safe integer');
    }
    this.name = name === undefined || name === null || name.length === 0 ? undefined : name;
    this.version = parsedVersion;
  }

  apply(record: R): R {
    const schema = this.target === 'key' ? record.keySchema : record.valueSchema;
    const value = this.target === 'key' ? record.key : record.value;
    if (schema === null || value === null || (this.name === undefined && this.version === undefined)) return record;

    const updatedSchema = withMetadata(schema, this.name, this.version);
    const updatedValue = schema.type === 'struct'
      ? copyStruct(requireStruct(value), updatedSchema)
      : value;
    if (this.target === 'key') {
      return record.newRecord(
        record.topic,
        record.kafkaPartition,
        updatedSchema,
        updatedValue,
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
      updatedSchema,
      updatedValue,
      record.timestamp,
      record.headers,
    );
  }

  close(): void {}
}

export class SetSchemaMetadataKey<R extends ConnectRecord<R>> extends SetSchemaMetadata<R> {
  constructor(config: Readonly<Record<string, unknown>> = {}) {
    super('key', config);
  }
}

export class SetSchemaMetadataValue<R extends ConnectRecord<R>> extends SetSchemaMetadata<R> {
  constructor(config: Readonly<Record<string, unknown>> = {}) {
    super('value', config);
  }
}

function withMetadata(schema: Schema, name: string | undefined, version: number | undefined): Schema {
  const options = copySchemaOptions(schema, name, version);
  switch (schema.type) {
    case 'array': return Schema.array(schema.valueSchema!, options);
    case 'map': return Schema.map(schema.keySchema!, schema.valueSchema!, options);
    case 'struct': return Schema.struct(schema.fields.map((field) => ({ name: field.name, schema: field.schema })), options);
    default: return Schema.primitive(schema.type, options);
  }
}

function copyStruct(source: Struct, schema: Schema): Struct {
  const value = new Struct(schema);
  for (const field of source.schema.fields) {
    value.put(field.name, source.has(field.name)
      ? source.get(field.name)
      : field.schema.hasDefaultValue ? field.schema.defaultValue : null);
  }
  return value;
}

function copySchemaOptions(
  schema: Schema,
  name: string | undefined,
  version: number | undefined,
): SchemaOptions {
  return {
    optional: schema.optional,
    ...(name === undefined ? (schema.name === undefined ? {} : { name: schema.name }) : { name }),
    ...(version === undefined ? (schema.version === undefined ? {} : { version: schema.version }) : { version }),
    ...(schema.doc === undefined ? {} : { doc: schema.doc }),
    parameters: schema.parameters,
    ...(schema.hasDefaultValue && schema.type !== 'struct' ? { defaultValue: schema.defaultValue } : {}),
  };
}

function requireStruct(value: unknown): Struct {
  if (!(value instanceof Struct)) throw new ConnectDataError('SetSchemaMetadata requires a struct value');
  return value;
}
