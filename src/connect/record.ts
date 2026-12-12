import { ConnectDataError, Schema } from './data.js';

export interface RecordHeader {
  readonly key: string;
  readonly schema?: Schema | null;
  readonly value?: unknown;
}

export interface SourceRecordOptions {
  readonly sourcePartition: Readonly<Record<string, unknown>>;
  readonly sourceOffset: Readonly<Record<string, unknown>>;
  readonly topic?: string | null;
  readonly kafkaPartition?: number | null;
  readonly keySchema?: Schema | null;
  readonly key?: unknown;
  readonly valueSchema?: Schema | null;
  readonly value?: unknown;
  readonly timestamp?: number | null;
  readonly headers?: readonly RecordHeader[];
}

export interface ConnectRecord<R extends ConnectRecord<R>> {
  readonly topic: string | null;
  readonly kafkaPartition: number | null;
  readonly keySchema: Schema | null;
  readonly key: unknown;
  readonly valueSchema: Schema | null;
  readonly value: unknown;
  readonly timestamp: number | null;
  readonly headers: readonly RecordHeader[];
  newRecord(
    topic: string | null,
    kafkaPartition: number | null,
    keySchema: Schema | null,
    key: unknown,
    valueSchema: Schema | null,
    value: unknown,
    timestamp: number | null,
    headers?: readonly RecordHeader[],
  ): R;
}

export class SourceRecord implements ConnectRecord<SourceRecord> {
  readonly sourcePartition: Readonly<Record<string, unknown>>;
  readonly sourceOffset: Readonly<Record<string, unknown>>;
  readonly topic: string | null;
  readonly kafkaPartition: number | null;
  readonly keySchema: Schema | null;
  readonly key: unknown;
  readonly valueSchema: Schema | null;
  readonly value: unknown;
  readonly timestamp: number | null;
  readonly headers: readonly RecordHeader[];

  constructor(options: SourceRecordOptions) {
    validateRecordMap(options.sourcePartition, 'sourcePartition');
    validateRecordMap(options.sourceOffset, 'sourceOffset');
    this.sourcePartition = Object.freeze({ ...options.sourcePartition });
    this.sourceOffset = Object.freeze({ ...options.sourceOffset });
    this.topic = options.topic ?? null;
    this.kafkaPartition = options.kafkaPartition ?? null;
    this.keySchema = options.keySchema ?? null;
    this.key = options.key ?? null;
    this.valueSchema = options.valueSchema ?? null;
    this.value = options.value ?? null;
    this.timestamp = options.timestamp ?? null;
    this.headers = Object.freeze((options.headers ?? []).map((header) => {
      if (typeof header.key !== 'string' || header.key.length === 0) {
        throw new ConnectDataError('Record header keys must be non-empty strings');
      }
      const schema = header.schema ?? null;
      const value = header.value ?? null;
      if (schema !== null) schema.validate(value, `header ${header.key}`);
      return Object.freeze({ key: header.key, schema, value });
    }));

    if (this.topic !== null && this.topic.length === 0) {
      throw new ConnectDataError('Record topic must be a non-empty string or null');
    }
    if (this.kafkaPartition !== null && (!Number.isSafeInteger(this.kafkaPartition) || this.kafkaPartition < 0)) {
      throw new ConnectDataError('Kafka partition must be a non-negative safe integer or null');
    }
    if (this.timestamp !== null && !Number.isSafeInteger(this.timestamp)) {
      throw new ConnectDataError('Record timestamp must be a safe integer or null');
    }
    if (this.keySchema !== null) this.keySchema.validate(this.key, 'record key');
    if (this.valueSchema !== null) this.valueSchema.validate(this.value, 'record value');
    Object.freeze(this);
  }

  newRecord(
    topic: string | null,
    kafkaPartition: number | null,
    keySchema: Schema | null,
    key: unknown,
    valueSchema: Schema | null,
    value: unknown,
    timestamp: number | null,
    headers: readonly RecordHeader[] = this.headers,
  ): SourceRecord {
    return new SourceRecord({
      sourcePartition: this.sourcePartition,
      sourceOffset: this.sourceOffset,
      topic,
      kafkaPartition,
      keySchema,
      key,
      valueSchema,
      value,
      timestamp,
      headers,
    });
  }
}

function validateRecordMap(value: unknown, name: string): asserts value is Readonly<Record<string, unknown>> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new ConnectDataError(`${name} must be an object`);
  }
}
