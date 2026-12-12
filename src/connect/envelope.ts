import { ConnectDataError, Schema, Struct, type SchemaFieldDefinition } from './data.js';
import { transactionBlockSchema } from './transaction.js';
import { eventTimestampValues, type EventTimestamp } from './timestamp.js';
import type { SourceRecord } from './record.js';

export const Operation = Object.freeze({
  READ: 'r',
  CREATE: 'c',
  UPDATE: 'u',
  DELETE: 'd',
  TRUNCATE: 't',
  MESSAGE: 'm',
} as const);

export type OperationCode = typeof Operation[keyof typeof Operation];

export const EnvelopeFieldName = Object.freeze({
  BEFORE: 'before',
  AFTER: 'after',
  OPERATION: 'op',
  SOURCE: 'source',
  TRANSACTION: 'transaction',
  TIMESTAMP: 'ts_ms',
  TIMESTAMP_US: 'ts_us',
  TIMESTAMP_NS: 'ts_ns',
} as const);

export class EnvelopeBuilder {
  private readonly fields = new Map<string, Schema>();
  private name: string | undefined;
  private doc: string | undefined;

  withRecord(schema: Schema): this {
    return this.withSchema(schema, EnvelopeFieldName.BEFORE, EnvelopeFieldName.AFTER);
  }

  withSource(schema: Schema): this {
    return this.withSchema(schema, EnvelopeFieldName.SOURCE);
  }

  withTransaction(schema: Schema): this {
    return this.withSchema(schema, EnvelopeFieldName.TRANSACTION);
  }

  withSchema(schema: Schema, ...fieldNames: string[]): this {
    if (!(schema instanceof Schema)) throw new ConnectDataError('Envelope field schemas must be Schema instances');
    for (const fieldName of fieldNames) {
      if (typeof fieldName !== 'string' || fieldName.length === 0) {
        throw new ConnectDataError('Envelope field names must be non-empty strings');
      }
      if (this.fields.has(fieldName)) throw new ConnectDataError(`Duplicate envelope field ${fieldName}`);
      this.fields.set(fieldName, schema);
    }
    return this;
  }

  withName(name: string): this {
    this.name = name;
    return this;
  }

  withDoc(doc: string): this {
    this.doc = doc;
    return this;
  }

  build(): Envelope {
    const required = [EnvelopeFieldName.BEFORE, EnvelopeFieldName.AFTER, EnvelopeFieldName.SOURCE];
    const missing = required.filter((fieldName) => !this.fields.has(fieldName));
    if (missing.length > 0) {
      throw new ConnectDataError(`Envelope schema is missing required fields ${missing.join(', ')}`);
    }

    const fields: SchemaFieldDefinition[] = [...this.fields].map(([name, schema]) => ({ name, schema }));
    if (!this.fields.has(EnvelopeFieldName.TRANSACTION)) {
      fields.push({ name: EnvelopeFieldName.TRANSACTION, schema: transactionBlockSchema() });
    }
    fields.push(
      { name: EnvelopeFieldName.OPERATION, schema: Schema.STRING_SCHEMA },
      { name: EnvelopeFieldName.TIMESTAMP, schema: Schema.primitive('int64', { optional: true }) },
      { name: EnvelopeFieldName.TIMESTAMP_US, schema: Schema.primitive('int64', { optional: true }) },
      { name: EnvelopeFieldName.TIMESTAMP_NS, schema: Schema.primitive('int64', { optional: true }) },
    );

    const options = {
      version: Envelope.SCHEMA_VERSION,
      ...(this.name === undefined ? {} : { name: this.name }),
      ...(this.doc === undefined ? {} : { doc: this.doc }),
    };
    return new Envelope(Schema.struct(fields, options));
  }
}

export class Envelope {
  static readonly SCHEMA_VERSION = 2;
  static readonly SCHEMA_NAME_SUFFIX = '.Envelope';
  static readonly FieldName = EnvelopeFieldName;
  static readonly Operation = Operation;

  constructor(readonly schema: Schema) {
    if (schema.type !== 'struct') throw new ConnectDataError('Envelope requires a struct schema');
  }

  static defineSchema(): EnvelopeBuilder {
    return new EnvelopeBuilder();
  }

  static fromSchema(schema: Schema): Envelope {
    return new Envelope(schema);
  }

  static operationFor(record: SourceRecord): OperationCode | null {
    const value = record.value;
    if (!(value instanceof Struct) || value.schema.field(EnvelopeFieldName.OPERATION) === undefined ||
      !value.has(EnvelopeFieldName.OPERATION)) return null;
    return operationForCode(value.get<unknown>(EnvelopeFieldName.OPERATION));
  }

  static schemaName(type: string): string {
    if (type.length === 0) throw new ConnectDataError('Envelope type name must be non-empty');
    return type + Envelope.SCHEMA_NAME_SUFFIX;
  }

  static isEnvelopeSchema(schema: Schema | string | null | undefined): boolean {
    const name = typeof schema === 'string' ? schema : schema?.name;
    return name?.endsWith(Envelope.SCHEMA_NAME_SUFFIX) ?? false;
  }

  read(record: unknown, source: Struct | null = null, timestamp: EventTimestamp | null = null): Struct {
    return this.createEvent(Operation.READ, record, source, timestamp);
  }

  create(record: unknown, source: Struct | null = null, timestamp: EventTimestamp | null = null): Struct {
    return this.createEvent(Operation.CREATE, record, source, timestamp);
  }

  update(
    before: unknown | null,
    after: unknown,
    source: Struct | null = null,
    timestamp: EventTimestamp | null = null,
  ): Struct {
    const event = this.baseEvent(Operation.UPDATE);
    if (before !== null) event.put(EnvelopeFieldName.BEFORE, before);
    event.put(EnvelopeFieldName.AFTER, after);
    return this.addSourceAndTimestamp(event, source, timestamp);
  }

  delete(before: unknown | null, source: Struct | null = null, timestamp: EventTimestamp | null = null): Struct {
    const event = this.baseEvent(Operation.DELETE);
    if (before !== null) event.put(EnvelopeFieldName.BEFORE, before);
    return this.addSourceAndTimestamp(event, source, timestamp);
  }

  truncate(source: Struct, timestamp: EventTimestamp): Struct {
    return this.addSourceAndTimestamp(this.baseEvent(Operation.TRUNCATE), source, timestamp);
  }

  message(source: Struct | null = null, timestamp: EventTimestamp | null = null): Struct {
    return this.addSourceAndTimestamp(this.baseEvent(Operation.MESSAGE), source, timestamp);
  }

  private createEvent(
    operation: OperationCode,
    record: unknown,
    source: Struct | null,
    timestamp: EventTimestamp | null,
  ): Struct {
    return this.addSourceAndTimestamp(this.baseEvent(operation).put(EnvelopeFieldName.AFTER, record), source, timestamp);
  }

  private baseEvent(operation: OperationCode): Struct {
    return new Struct(this.schema).put(EnvelopeFieldName.OPERATION, operation);
  }

  private addSourceAndTimestamp(
    event: Struct,
    source: Struct | null,
    timestamp: EventTimestamp | null,
  ): Struct {
    if (source !== null) event.put(EnvelopeFieldName.SOURCE, source);
    if (timestamp !== null) {
      const values = eventTimestampValues(timestamp);
      event.put(EnvelopeFieldName.TIMESTAMP, values.milliseconds);
      event.put(EnvelopeFieldName.TIMESTAMP_US, values.microseconds);
      event.put(EnvelopeFieldName.TIMESTAMP_NS, values.nanoseconds);
    }
    return event;
  }
}

export function operationForCode(code: unknown): OperationCode | null {
  if (typeof code !== 'string') return null;
  switch (code.toLowerCase()) {
    case Operation.READ: return Operation.READ;
    case Operation.CREATE: return Operation.CREATE;
    case Operation.UPDATE: return Operation.UPDATE;
    case Operation.DELETE: return Operation.DELETE;
    case Operation.TRUNCATE: return Operation.TRUNCATE;
    case Operation.MESSAGE: return Operation.MESSAGE;
    default: return null;
  }
}
