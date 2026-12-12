import { ConnectDataError, Schema } from './data.js';
import type { ConnectRecord, RecordHeader } from './record.js';

export type SinkTimestampType = 'CREATE_TIME' | 'LOG_APPEND_TIME' | 'NO_TIMESTAMP_TYPE';

export interface SinkRecordOptions {
  readonly topic: string;
  readonly kafkaPartition: number;
  readonly keySchema?: Schema | null;
  readonly key?: unknown;
  readonly valueSchema?: Schema | null;
  readonly value?: unknown;
  readonly kafkaOffset: bigint;
  readonly timestamp?: number | null;
  readonly timestampType?: SinkTimestampType;
  readonly headers?: readonly RecordHeader[];
  readonly originalTopic?: string;
  readonly originalKafkaPartition?: number;
  readonly originalKafkaOffset?: bigint;
}

export class SinkRecord implements ConnectRecord<SinkRecord> {
  readonly topic: string;
  readonly kafkaPartition: number;
  readonly keySchema: Schema | null;
  readonly key: unknown;
  readonly valueSchema: Schema | null;
  readonly value: unknown;
  readonly timestamp: number | null;
  readonly headers: readonly RecordHeader[];
  readonly kafkaOffset: bigint;
  readonly timestampType: SinkTimestampType;
  readonly originalTopic: string;
  readonly originalKafkaPartition: number;
  readonly originalKafkaOffset: bigint;

  constructor(options: SinkRecordOptions) {
    if (typeof options.topic !== 'string' || options.topic.length === 0) {
      throw new ConnectDataError('Sink record topic must be a non-empty string');
    }
    if (!Number.isSafeInteger(options.kafkaPartition) || options.kafkaPartition < 0) {
      throw new ConnectDataError('Sink record partition must be a non-negative safe integer');
    }
    if (typeof options.kafkaOffset !== 'bigint' || options.kafkaOffset < 0n) {
      throw new ConnectDataError('Sink record offset must be a non-negative bigint');
    }
    const timestampType = options.timestampType ?? 'NO_TIMESTAMP_TYPE';
    if (timestampType !== 'CREATE_TIME' && timestampType !== 'LOG_APPEND_TIME' &&
      timestampType !== 'NO_TIMESTAMP_TYPE') {
      throw new ConnectDataError('Sink record timestampType is invalid');
    }

    this.topic = options.topic;
    this.kafkaPartition = options.kafkaPartition;
    this.keySchema = options.keySchema ?? null;
    this.key = options.key ?? null;
    this.valueSchema = options.valueSchema ?? null;
    this.value = options.value ?? null;
    this.timestamp = options.timestamp ?? null;
    this.timestampType = timestampType;
    this.kafkaOffset = options.kafkaOffset;
    this.originalTopic = options.originalTopic ?? options.topic;
    this.originalKafkaPartition = options.originalKafkaPartition ?? options.kafkaPartition;
    this.originalKafkaOffset = options.originalKafkaOffset ?? options.kafkaOffset;
    this.headers = Object.freeze((options.headers ?? []).map((header) => {
      if (typeof header.key !== 'string' || header.key.length === 0) {
        throw new ConnectDataError('Record header keys must be non-empty strings');
      }
      const schema = header.schema ?? null;
      const value = header.value ?? null;
      if (schema !== null) schema.validate(value, `header ${header.key}`);
      return Object.freeze({ key: header.key, schema, value });
    }));

    if (typeof this.originalTopic !== 'string' || this.originalTopic.length === 0) {
      throw new ConnectDataError('Original sink record topic must be non-empty');
    }
    if (!Number.isSafeInteger(this.originalKafkaPartition) || this.originalKafkaPartition < 0) {
      throw new ConnectDataError('Original sink record partition must be a non-negative safe integer');
    }
    if (typeof this.originalKafkaOffset !== 'bigint' || this.originalKafkaOffset < 0n) {
      throw new ConnectDataError('Original sink record offset must be a non-negative bigint');
    }
    if (this.timestamp !== null && !Number.isSafeInteger(this.timestamp)) {
      throw new ConnectDataError('Sink record timestamp must be a safe integer or null');
    }
    if (this.keySchema !== null) this.keySchema.validate(this.key, 'sink record key');
    if (this.valueSchema !== null) this.valueSchema.validate(this.value, 'sink record value');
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
  ): SinkRecord {
    if (topic === null || kafkaPartition === null) {
      throw new ConnectDataError('Sink records require a topic and partition');
    }
    return new SinkRecord({
      topic,
      kafkaPartition,
      keySchema,
      key,
      valueSchema,
      value,
      kafkaOffset: this.kafkaOffset,
      timestamp,
      timestampType: this.timestampType,
      headers,
      originalTopic: this.originalTopic,
      originalKafkaPartition: this.originalKafkaPartition,
      originalKafkaOffset: this.originalKafkaOffset,
    });
  }
}
