/// <reference lib="esnext.disposable" preserve="true" />
import { ConnectDataError, Schema, Struct, type SchemaFieldDefinition } from '../connect/data.js';
import { Envelope, EnvelopeFieldName } from '../connect/envelope.js';
import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';
import { EventRouter } from './outbox-event-router.js';
import { convertMongoOutboxDocument } from './extract-new-document-state.js';

const CONFIG_MAP: Readonly<Record<string, string>> = Object.freeze({
  'collection.field.event.id': 'table.field.event.id',
  'collection.field.event.key': 'table.field.event.key',
  'collection.field.event.type': 'table.field.event.type',
  'collection.field.event.timestamp': 'table.field.event.timestamp',
  'collection.field.event.payload': 'table.field.event.payload',
  'collection.fields.additional.placement': 'table.fields.additional.placement',
  'collection.field.additional.missing': 'table.field.additional.missing',
  'collection.field.event.schema.version': 'table.field.event.schema.version',
  'route.by.field': 'route.by.field',
  'route.topic.regex': 'route.topic.regex',
  'route.topic.replacement': 'route.topic.replacement',
  'route.tombstone.on.empty.payload': 'route.tombstone.on.empty.payload',
  'operation.invalid.behavior': 'table.op.invalid.behavior',
});

/** Routes MongoDB outbox collection inserts using the shared Debezium outbox event router. */
export class MongoEventRouter<R extends ConnectRecord<R>> implements Transformation<R> {
  private fieldTimestamp: string | null = null;
  private fieldPayload = 'payload';
  private expandPayload = false;
  private router = new EventRouter<R>();

  constructor(config: Readonly<Record<string, unknown>> = {}) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    this.fieldTimestamp = optionalString(config['collection.field.event.timestamp'], 'collection.field.event.timestamp');
    this.fieldPayload = readString(config['collection.field.event.payload'], 'payload', 'collection.field.event.payload');
    this.expandPayload = readBoolean(config['collection.expand.json.payload'], false, 'collection.expand.json.payload');

    const routerConfig: Record<string, unknown> = {};
    for (const [source, target] of Object.entries(CONFIG_MAP)) {
      if (config[source] !== undefined) routerConfig[target] = config[source];
    }
    if (config['collection.field.event.id'] === undefined) routerConfig['table.field.event.id'] = '_id';
    this.router = new EventRouter<R>(routerConfig);
  }

  apply(record: R): R | null {
    if (!(record.value instanceof Struct) || !Envelope.isEnvelopeSchema(record.valueSchema ?? record.value.schema)) {
      return this.router.apply(record);
    }
    const envelope = record.value;
    const envelopeSchema = record.valueSchema ?? envelope.schema;
    const afterField = envelopeSchema.field(EnvelopeFieldName.AFTER);
    if (afterField === undefined) return this.router.apply(record);
    const after = envelope.get<unknown>(EnvelopeFieldName.AFTER);
    if (typeof after !== 'string') return this.router.apply(record);

    const converted = convertMongoOutboxDocument(
      after,
      afterField.schema.name,
      this.fieldTimestamp,
      this.fieldPayload,
      this.expandPayload,
    );
    const valueFields: SchemaFieldDefinition[] = envelopeSchema.fields
      .filter((field) => field.name !== EnvelopeFieldName.AFTER)
      .map((field) => ({ name: field.name, schema: field.schema }));
    valueFields.push({ name: EnvelopeFieldName.AFTER, schema: converted.schema });
    const valueSchema = Schema.struct(valueFields, schemaOptions(envelopeSchema));
    const value = new Struct(valueSchema);
    for (const field of envelopeSchema.fields) {
      if (field.name !== EnvelopeFieldName.AFTER) value.put(field.name, envelope.get(field.name));
    }
    value.put(EnvelopeFieldName.AFTER, converted.value).validate();
    return this.router.apply(record.newRecord(
      record.topic,
      record.kafkaPartition,
      record.keySchema,
      record.key,
      valueSchema,
      value,
      record.timestamp,
      record.headers,
    ));
  }

  close(): void {
    this.router.close();
  }

  [Symbol.dispose](): void {
    this.close();
  }
}

function schemaOptions(schema: Schema): import('../connect/data.js').SchemaOptions {
  return {
    ...(schema.name === undefined ? {} : { name: schema.name }),
    ...(schema.version === undefined ? {} : { version: schema.version }),
    ...(schema.doc === undefined ? {} : { doc: schema.doc }),
    ...(Object.keys(schema.parameters).length === 0 ? {} : { parameters: schema.parameters }),
    ...(schema.optional ? { optional: true } : {}),
  };
}

function readString(value: unknown, fallback: string, name: string): string {
  if (value === undefined || value === null) return fallback;
  if (typeof value !== 'string' || value.length === 0) throw new ConnectDataError(`${name} must be a non-empty string`);
  return value;
}

function optionalString(value: unknown, name: string): string | null {
  if (value === undefined || value === null || value === '') return null;
  if (typeof value !== 'string') throw new ConnectDataError(`${name} must be a string`);
  return value;
}

function readBoolean(value: unknown, fallback: boolean, name: string): boolean {
  if (value === undefined) return fallback;
  if (typeof value === 'boolean') return value;
  if (typeof value === 'string' && /^(true|false)$/i.test(value.trim())) return value.trim().toLowerCase() === 'true';
  throw new ConnectDataError(`${name} must be true or false`);
}
