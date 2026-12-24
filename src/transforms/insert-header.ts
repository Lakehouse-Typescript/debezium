import { Buffer } from 'node:buffer';
import { ConnectDataError, Schema } from '../connect/data.js';
import { SimpleHeaderConverter } from '../connect/native-converters.js';
import type { ConnectRecord, RecordHeader } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';

export class InsertHeader<R extends ConnectRecord<R>> implements Transformation<R> {
  private header: RecordHeader = { key: '', schema: Schema.STRING_SCHEMA, value: '' };

  constructor(config: Readonly<Record<string, unknown>> = {}) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    const name = config['header'];
    const value = config['value.literal'];
    if (typeof name !== 'string' || name.trim().length === 0) {
      throw new ConnectDataError('header must be a non-empty string');
    }
    if (typeof value !== 'string') throw new ConnectDataError('value.literal must be a string');
    // Kafka Connect infers the header type from the literal, such as INT8 for 5 and BOOLEAN for true.
    const parsed = new SimpleHeaderConverter().toConnectHeader('', name, Buffer.from(value, 'utf8'));
    this.header = Object.freeze({ key: name, schema: parsed.schema, value: parsed.value });
  }

  apply(record: R): R {
    return record.newRecord(
      record.topic,
      record.kafkaPartition,
      record.keySchema,
      record.key,
      record.valueSchema,
      record.value,
      record.timestamp,
      [...record.headers, this.header],
    );
  }

  close(): void {}
}
