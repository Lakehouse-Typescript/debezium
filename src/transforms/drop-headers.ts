import { ConnectDataError } from '../connect/data.js';
import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';

export class DropHeaders<R extends ConnectRecord<R>> implements Transformation<R> {
  private names: ReadonlySet<string> = new Set();

  constructor(config: Readonly<Record<string, unknown>> = {}) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    const raw = config['headers'];
    const headers = typeof raw === 'string'
      ? raw.split(',').map((name) => name.trim())
      : Array.isArray(raw) && raw.every((name) => typeof name === 'string')
        ? raw.map((name) => name.trim())
        : null;
    if (headers === null || headers.some((name) => name.length === 0)) {
      throw new ConnectDataError('headers must be a list of non-empty names');
    }
    if (new Set(headers).size !== headers.length) throw new ConnectDataError('headers must not contain duplicates');
    this.names = new Set(headers);
  }

  apply(record: R): R {
    const headers = record.headers.filter((header) => !this.names.has(header.key));
    if (headers.length === record.headers.length) return record;
    return record.newRecord(
      record.topic,
      record.kafkaPartition,
      record.keySchema,
      record.key,
      record.valueSchema,
      record.value,
      record.timestamp,
      headers,
    );
  }

  close(): void {}
}
