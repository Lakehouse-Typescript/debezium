import { ConnectDataError, Schema, Struct, type SchemaFieldDefinition } from '../connect/data.js';
import { Envelope, EnvelopeFieldName, Operation } from '../connect/envelope.js';
import type { ConnectRecord, RecordHeader } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';
import { expandJsonPayload, type JsonPayloadOptions } from './outbox-json-payload.js';
import { applyJavaRegexReplacement, compileJavaFullMatch } from './regex-router.js';

type AdditionalFieldPlacement = 'header' | 'envelope' | 'partition';
type InvalidOperationBehavior = 'warn' | 'error' | 'fatal';

interface AdditionalField {
  readonly field: string;
  readonly placement: AdditionalFieldPlacement;
  readonly alias: string;
}

export class EventRouter<R extends ConnectRecord<R>> implements Transformation<R> {
  private eventIdField = 'id';
  private eventKeyField = 'aggregateid';
  private eventPayloadField = 'payload';
  private eventTimestampField: string | null = null;
  private schemaVersionField: string | null = null;
  private routeByField = 'aggregatetype';
  private routePattern = compileJavaFullMatch('(?<routedByValue>.*)');
  private routeReplacement = 'outbox.event.${routedByValue}';
  private additionalFields: readonly AdditionalField[] = Object.freeze([]);
  private missingFieldBehavior: 'error' | 'ignore' = 'error';
  private invalidOperationBehavior: InvalidOperationBehavior = 'warn';
  private tombstoneOnEmptyPayload = false;
  private jsonPayload: JsonPayloadOptions | null = null;

  constructor(config: Readonly<Record<string, unknown>> = {}) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    this.eventIdField = readString(config['table.field.event.id'], 'id', 'table.field.event.id');
    this.eventKeyField = readString(config['table.field.event.key'], 'aggregateid', 'table.field.event.key');
    this.eventPayloadField = readString(config['table.field.event.payload'], 'payload', 'table.field.event.payload');
    this.eventTimestampField = optionalString(config['table.field.event.timestamp'], 'table.field.event.timestamp');
    this.schemaVersionField = optionalString(config['table.field.event.schema.version'], 'table.field.event.schema.version');
    this.routeByField = readString(config['route.by.field'], 'aggregatetype', 'route.by.field');
    this.routeReplacement = readString(config['route.topic.replacement'], 'outbox.event.${routedByValue}', 'route.topic.replacement');
    this.routePattern = readPattern(config['route.topic.regex'], '(?<routedByValue>.*)');
    this.additionalFields = parseAdditionalFields(config['table.fields.additional.placement']);
    this.missingFieldBehavior = readEnum(config['table.field.additional.missing'], 'error', ['error', 'ignore'],
      'table.field.additional.missing');
    this.invalidOperationBehavior = readEnum(config['table.op.invalid.behavior'], 'warn', ['warn', 'error', 'fatal'],
      'table.op.invalid.behavior');
    this.tombstoneOnEmptyPayload = readBoolean(config['route.tombstone.on.empty.payload'], false,
      'route.tombstone.on.empty.payload');
    const jsonPayload = Object.freeze({
      nullBehavior: readEnum(config['table.json.payload.null.behavior'], 'ignore', ['ignore', 'optional_bytes'],
        'table.json.payload.null.behavior'),
      emptyArrayBehavior: readEnum(config['table.json.payload.empty.array.behavior'], 'ignore', ['ignore', 'optional_string'],
        'table.json.payload.empty.array.behavior'),
    });
    this.jsonPayload = readBoolean(config['table.expand.json.payload'], false, 'table.expand.json.payload') ? jsonPayload : null;
  }

  apply(record: R): R | null {
    if (record.value === null) return null;
    if (!(record.value instanceof Struct) || !Envelope.isEnvelopeSchema(record.valueSchema)) return record;
    const envelope = record.value;
    const operation = envelope.schema.field(EnvelopeFieldName.OPERATION) === undefined
      ? null
      : envelope.get<unknown>(EnvelopeFieldName.OPERATION);
    if (typeof operation !== 'string') return record;
    if (operation === Operation.DELETE) return null;
    if (operation === Operation.UPDATE) {
      if (this.invalidOperationBehavior === 'fatal') {
        throw new ConnectDataError('EventRouter received an unexpected update event');
      }
      return null;
    }

    const afterSchema = record.valueSchema?.field(EnvelopeFieldName.AFTER)?.schema;
    const event = envelope.get<unknown>(EnvelopeFieldName.AFTER);
    if (afterSchema?.type !== 'struct' || !(event instanceof Struct)) {
      throw new ConnectDataError('EventRouter requires a struct in the Debezium after field');
    }
    const payloadField = requireField(event.schema, this.eventPayloadField);
    const idField = requireField(event.schema, this.eventIdField);
    requireField(event.schema, this.routeByField);
    let payloadSchema = payloadField.schema;
    let payload = event.get<unknown>(this.eventPayloadField);
    const expanded = this.jsonPayload !== null && typeof payload === 'string' ? expandJsonPayload(payload, this.jsonPayload) : null;
    if (expanded !== null) ({ schema: payloadSchema, value: payload } = expanded);
    const routedBy = event.get<unknown>(this.routeByField);
    if (typeof routedBy !== 'string') {
      throw new ConnectDataError(`EventRouter field ${this.routeByField} must contain a string`);
    }

    const eventTimestamp = this.eventTimestampField === null
      ? readTimestamp(envelope.get<unknown>(EnvelopeFieldName.TIMESTAMP))
      : this.timestampFromField(event, this.eventTimestampField, envelope);

    let headers: readonly RecordHeader[] = Object.freeze([
      ...record.headers,
      { key: 'id', schema: idField.schema, value: event.get(this.eventIdField) },
    ]);
    // The routed topic has its own partitions, so the outbox table's partition does not apply.
    let partition: number | null = null;
    for (const addition of this.additionalFields) {
      const field = event.schema.field(addition.field);
      if (field === undefined) {
        if (this.missingFieldBehavior === 'error') {
          throw new ConnectDataError(`EventRouter field ${addition.field} is missing from the outbox event`);
        }
        continue;
      }
      if (addition.placement === 'header') {
        headers = Object.freeze([...headers, {
          key: addition.alias,
          schema: field.schema,
          value: event.get(addition.field),
        }]);
      } else if (addition.placement === 'partition') {
        const value = event.get<unknown>(addition.field);
        if (value !== null && (typeof value !== 'number' || !Number.isInteger(value))) {
          throw new ConnectDataError(`EventRouter partition field ${addition.field} must contain an integer`);
        }
        partition = value;
      }
    }

    const envelopeAdditions = this.additionalFields.filter((field) => field.placement === 'envelope');
    let valueSchema: Schema | null = payloadSchema;
    let value = payload;
    if (envelopeAdditions.length > 0) {
      const definitions: SchemaFieldDefinition[] = [{ name: 'payload', schema: payloadSchema }];
      for (const addition of envelopeAdditions) {
        const field = event.schema.field(addition.field);
        if (field === undefined) {
          if (this.missingFieldBehavior === 'ignore') continue;
          throw new ConnectDataError(`EventRouter field ${addition.field} is missing from the outbox event`);
        }
        definitions.push({ name: addition.alias, schema: field.schema });
      }
      const version = this.schemaVersionField === null
        ? undefined
        : this.readSchemaVersion(event, this.schemaVersionField);
      valueSchema = Schema.struct(definitions, {
        name: eventEnvelopeSchemaName(event.schema.name, routedBy),
        ...(version === undefined ? {} : { version }),
      });
      const wrapped = new Struct(valueSchema).put('payload', payload);
      for (const addition of envelopeAdditions) {
        const field = event.schema.field(addition.field);
        if (field !== undefined) wrapped.put(addition.alias, event.get(addition.field));
      }
      value = wrapped;
    }

    if (this.tombstoneOnEmptyPayload && isEmptyPayload(payload)) {
      valueSchema = null;
      value = null;
    }

    const keyField = event.schema.field(this.eventKeyField);
    const keySchema = keyField?.schema ?? Schema.STRING_SCHEMA;
    const key = keyField === undefined ? null : event.get(this.eventKeyField);
    const topic = routeTopic(routedBy, this.routePattern, this.routeReplacement);
    return record.newRecord(topic, partition, keySchema, key, valueSchema, value, eventTimestamp, headers);
  }

  close(): void {}

  private timestampFromField(event: Struct, fieldName: string, envelope: Struct): number | null {
    const field = event.schema.field(fieldName);
    if (field === undefined) throw new ConnectDataError(`EventRouter timestamp field ${fieldName} is missing from the outbox event`);
    if (field.schema.type !== 'int64') throw new ConnectDataError(`EventRouter timestamp field ${fieldName} must be an int64`);
    const value = event.get<unknown>(fieldName);
    if (value === null) return readTimestamp(envelope.get(EnvelopeFieldName.TIMESTAMP));
    switch (field.schema.name) {
      case 'io.debezium.time.Timestamp':
      case 'org.apache.kafka.connect.data.Timestamp':
        return readTimestamp(value);
      case 'io.debezium.time.MicroTimestamp':
        return epochMilliseconds(value, 1_000n);
      case 'io.debezium.time.NanoTimestamp':
        return epochMilliseconds(value, 1_000_000n);
      default:
        throw new ConnectDataError(`EventRouter timestamp field ${fieldName} has unsupported schema ${field.schema.name ?? field.schema.type}`);
    }
  }

  private readSchemaVersion(event: Struct, fieldName: string): number | undefined {
    const field = requireField(event.schema, fieldName);
    const value = event.get<unknown>(fieldName);
    if (value === null) return undefined;
    if (field.schema.type !== 'int32' || typeof value !== 'number' || !Number.isInteger(value)) {
      throw new ConnectDataError(`EventRouter schema version field ${fieldName} must be an int32`);
    }
    return value;
  }
}

function routeTopic(value: string, pattern: RegExp, replacement: string): string {
  const match = pattern.exec(value);
  if (match === null) return value;
  return applyJavaRegexReplacement(match, replacement, 'EventRouter');
}

function eventEnvelopeSchemaName(envelopeName: string | undefined, routedTopic: string): string {
  if (envelopeName === undefined) return routedTopic;
  const lastDot = envelopeName.lastIndexOf('.');
  return lastDot < 0
    ? `${routedTopic}.${envelopeName}`
    : `${envelopeName.slice(0, lastDot + 1)}${routedTopic}.${envelopeName.slice(lastDot + 1)}`;
}

function requireField(schema: Schema, name: string) {
  const field = schema.field(name);
  if (field === undefined) throw new ConnectDataError(`EventRouter field ${name} is missing from the outbox event`);
  return field;
}

function parseAdditionalFields(value: unknown): readonly AdditionalField[] {
  if (value === undefined || value === null || value === '') return Object.freeze([]);
  const entries = typeof value === 'string' ? value.split(',') : Array.isArray(value) ? value : null;
  if (entries === null || entries.some((entry) => typeof entry !== 'string')) {
    throw new ConnectDataError('table.fields.additional.placement must be a comma-separated list');
  }
  return Object.freeze((entries as string[]).map((entry) => {
    const parts = entry.split(':').map((part) => part.trim());
    if (parts.length < 2 || parts.length > 3 || parts.some((part) => part.length === 0)) {
      throw new ConnectDataError(`Invalid additional field placement ${entry}`);
    }
    const placement = parts[1] as AdditionalFieldPlacement;
    if (!['header', 'envelope', 'partition'].includes(placement)) {
      throw new ConnectDataError(`Invalid additional field placement ${placement}`);
    }
    return Object.freeze({ field: parts[0]!, placement, alias: parts[2] ?? parts[0]! });
  }));
}

function readString(value: unknown, fallback: string, name: string): string {
  if (value === undefined || value === null) return fallback;
  if (typeof value !== 'string') throw new ConnectDataError(`${name} must be a string`);
  if (value.length === 0) throw new ConnectDataError(`${name} must be a non-empty string`);
  return value;
}

function optionalString(value: unknown, name: string): string | null {
  if (value === undefined || value === null || value === '') return null;
  if (typeof value !== 'string') throw new ConnectDataError(`${name} must be a string`);
  return value;
}

function readPattern(value: unknown, fallback: string): RegExp {
  if (value === undefined || value === null) return compileJavaFullMatch(fallback);
  if (typeof value !== 'string') throw new ConnectDataError('route.topic.regex must be a string');
  try {
    return compileJavaFullMatch(value);
  } catch (error) {
    throw new ConnectDataError('route.topic.regex is invalid', { cause: error });
  }
}

function readBoolean(value: unknown, fallback: boolean, name: string): boolean {
  if (value === undefined || value === null) return fallback;
  if (typeof value === 'boolean') return value;
  if (typeof value === 'string' && value.toLowerCase() === 'true') return true;
  if (typeof value === 'string' && value.toLowerCase() === 'false') return false;
  throw new ConnectDataError(`${name} must be true or false`);
}

function readEnum<const T extends readonly string[]>(value: unknown, fallback: T[number], allowed: T, name: string): T[number] {
  if (value === undefined || value === null) return fallback;
  if (typeof value !== 'string') throw new ConnectDataError(`${name} must be a string`);
  const normalized = value.toLowerCase();
  if (!(allowed as readonly string[]).includes(normalized)) {
    throw new ConnectDataError(`${name} must be one of ${allowed.join(', ')}`);
  }
  return normalized as T[number];
}

function readTimestamp(value: unknown): number | null {
  if (typeof value === 'bigint') {
    const timestamp = Number(value);
    return Number.isSafeInteger(timestamp) ? timestamp : null;
  }
  return typeof value === 'number' && Number.isSafeInteger(value) ? value : null;
}

function epochMilliseconds(value: unknown, unitsPerMillisecond: bigint): number {
  const units = typeof value === 'bigint' ? value : BigInt(value as number);
  const quotient = units / unitsPerMillisecond;
  return Number(units % unitsPerMillisecond < 0n ? quotient - 1n : quotient);
}

function isEmptyPayload(value: unknown): boolean {
  if (value === null || value === undefined) return true;
  if (typeof value === 'string') return value.trim().length === 0;
  if (value instanceof Uint8Array) return value.length === 0;
  return false;
}
