/// <reference lib="esnext.disposable" preserve="true" />
import { ConnectDataError, Schema, Struct, type SchemaFieldDefinition } from '../connect/data.js';
import { SinkRecord } from '../connect/sink-record.js';
import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';
import { createNullPrototypeMap, isSchemalessMap, readSchemaDefault } from './field-path.js';

export type InsertFieldTarget = 'key' | 'value';

interface Insertion {
  readonly name: string;
  readonly optional: boolean;
  readonly kind: 'topic' | 'partition' | 'offset' | 'timestamp' | 'static';
}

const TIMESTAMP_SCHEMA_NAME = 'org.apache.kafka.connect.data.Timestamp';

export class InsertField<R extends ConnectRecord<R>> implements Transformation<R> {
  private insertions: readonly Insertion[] = [];
  private staticValue: string | null = null;
  private replaceNullWithDefault = true;
  private schemaCache = new WeakMap<Schema, Schema>();

  constructor(private readonly target: InsertFieldTarget, config: Readonly<Record<string, unknown>> = {}) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    const fields = [
      ['topic.field', 'topic'],
      ['partition.field', 'partition'],
      ['offset.field', 'offset'],
      ['timestamp.field', 'timestamp'],
      ['static.field', 'static'],
    ] as const;
    this.insertions = Object.freeze(fields.flatMap(([configName, kind]) => {
      const value = config[configName];
      if (value === undefined || value === null) return [];
      if (typeof value !== 'string') throw new ConnectDataError(`${configName} must be a string`);
      const optional = value.endsWith('!') ? false : true;
      const name = value.endsWith('!') || value.endsWith('?') ? value.slice(0, -1) : value;
      if (name.length === 0) throw new ConnectDataError(`${configName} must specify a field name`);
      return [{ name, optional, kind }];
    }));
    if (this.insertions.length === 0) throw new ConnectDataError('InsertField requires at least one field insertion');
    const staticValue = config['static.value'];
    if (staticValue !== undefined && staticValue !== null && typeof staticValue !== 'string') {
      throw new ConnectDataError('static.value must be a string');
    }
    this.staticValue = staticValue ?? null;
    if (this.insertions.some((insertion) => insertion.kind === 'static') && this.staticValue === null) {
      throw new ConnectDataError('static.value is required when static.field is set');
    }
    this.replaceNullWithDefault = readBoolean(config['replace.null.with.default'], true);
    this.schemaCache = new WeakMap<Schema, Schema>();
  }

  apply(record: R): R {
    const isKey = this.target === 'key';
    const schema = isKey ? record.keySchema : record.valueSchema;
    const value = isKey ? record.key : record.value;
    if (value === null) return record;

    let updatedSchema: Schema | null = null;
    let updatedValue: unknown;
    if (schema === null) {
      if (!isSchemalessMap(value)) throw new ConnectDataError('InsertField requires a map when a schema is absent');
      const entries = this.insertions.flatMap((insertion): Array<readonly [string, unknown]> => {
        const fieldValue = this.metadataValue(record, insertion);
        return fieldValue === SKIP_FIELD ? [] : [[insertion.name, fieldValue] as const];
      });
      updatedValue = value instanceof Map
        ? new Map([...value.entries(), ...entries])
        : createNullPrototypeMap([...Object.entries(value), ...entries]);
    } else {
      if (!(value instanceof Struct)) throw new ConnectDataError('InsertField requires a struct value when a schema is present');
      updatedSchema = this.schemaCache.get(schema) ?? null;
      if (updatedSchema === null) {
        const fields: SchemaFieldDefinition[] = schema.fields.map((field) => ({ name: field.name, schema: field.schema }));
        for (const insertion of this.insertions) fields.push({ name: insertion.name, schema: insertionSchema(insertion) });
        updatedSchema = Schema.struct(fields, {
          optional: schema.optional,
          ...(schema.name === undefined ? {} : { name: schema.name }),
          ...(schema.version === undefined ? {} : { version: schema.version }),
          ...(schema.doc === undefined ? {} : { doc: schema.doc }),
          parameters: schema.parameters,
        });
        this.schemaCache.set(schema, updatedSchema);
      }
      const updated = new Struct(updatedSchema);
      for (const field of schema.fields) {
        const valueWithDefault = readSchemaDefault(value.get(field.name), field.schema, this.replaceNullWithDefault);
        updated.put(field.name, valueWithDefault);
      }
      for (const insertion of this.insertions) {
        const fieldValue = this.metadataValue(record, insertion);
        if (fieldValue !== SKIP_FIELD) updated.put(insertion.name, fieldValue);
      }
      updatedValue = updated;
    }

    return isKey
      ? record.newRecord(
        record.topic, record.kafkaPartition, updatedSchema, updatedValue,
        record.valueSchema, record.value, record.timestamp, record.headers,
      )
      : record.newRecord(
        record.topic, record.kafkaPartition, record.keySchema, record.key,
        updatedSchema, updatedValue, record.timestamp, record.headers,
      );
  }

  close(): void {
    this.schemaCache = new WeakMap<Schema, Schema>();
  }

  [Symbol.dispose](): void {
    this.close();
  }

  private metadataValue(record: R, insertion: Insertion): unknown | typeof SKIP_FIELD {
    switch (insertion.kind) {
      case 'topic': return record.topic ?? (insertion.optional ? SKIP_FIELD : null);
      case 'partition': return record.kafkaPartition ?? (insertion.optional ? SKIP_FIELD : null);
      case 'offset':
        if (!(record instanceof SinkRecord)) throw new ConnectDataError('offset.field is only available for sink records');
        return record.kafkaOffset;
      case 'timestamp': return record.timestamp === null
        ? insertion.optional ? SKIP_FIELD : null
        : BigInt(record.timestamp);
      case 'static': return this.staticValue;
    }
  }
}

export class InsertFieldKey<R extends ConnectRecord<R>> extends InsertField<R> {
  constructor(config: Readonly<Record<string, unknown>> = {}) {
    super('key', config);
  }
}

export class InsertFieldValue<R extends ConnectRecord<R>> extends InsertField<R> {
  constructor(config: Readonly<Record<string, unknown>> = {}) {
    super('value', config);
  }
}

const SKIP_FIELD = Symbol('skip-field');

function insertionSchema(insertion: Insertion): Schema {
  let type: Schema;
  switch (insertion.kind) {
    case 'topic':
    case 'static':
      type = Schema.STRING_SCHEMA;
      break;
    case 'partition':
      type = Schema.INT32_SCHEMA;
      break;
    case 'offset':
      type = Schema.INT64_SCHEMA;
      break;
    case 'timestamp':
      type = Schema.primitive('int64', { name: TIMESTAMP_SCHEMA_NAME, version: 1 });
      break;
  }
  return insertion.optional ? type.withOptional() : type;
}

function readBoolean(value: unknown, fallback: boolean): boolean {
  if (value === undefined || value === null) return fallback;
  if (typeof value === 'boolean') return value;
  if (typeof value === 'string') {
    if (value.toLowerCase() === 'true') return true;
    if (value.toLowerCase() === 'false') return false;
  }
  throw new ConnectDataError('replace.null.with.default must be true or false');
}
