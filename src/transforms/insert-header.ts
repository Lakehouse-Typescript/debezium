import { ConnectDataError, Schema } from '../connect/data.js';
import type { ConnectRecord, RecordHeader } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';

export class InsertHeader<R extends ConnectRecord<R>> implements Transformation<R> {
  private name = '';
  private value = '';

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
    this.name = name;
    this.value = value;
  }

  apply(record: R): R {
    const header: RecordHeader = { key: this.name, schema: Schema.STRING_SCHEMA, value: this.value };
    return record.newRecord(
      record.topic,
      record.kafkaPartition,
      record.keySchema,
      record.key,
      record.valueSchema,
      record.value,
      record.timestamp,
      [...record.headers, header],
    );
  }

  close(): void {}
}
