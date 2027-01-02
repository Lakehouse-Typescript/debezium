/// <reference lib="esnext.disposable" preserve="true" />
import { ConnectDataError, Schema, Struct } from '../connect/data.js';
import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';

export type HoistFieldTarget = 'key' | 'value';

export class HoistField<R extends ConnectRecord<R>> implements Transformation<R> {
  private field = '';
  private schemaCache = new WeakMap<Schema, Schema>();

  constructor(private readonly target: HoistFieldTarget, config: Readonly<Record<string, unknown>> = {}) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    const field = config['field'];
    if (typeof field !== 'string' || field.length === 0) throw new ConnectDataError('field must be a non-empty string');
    this.field = field;
    this.schemaCache = new WeakMap<Schema, Schema>();
  }

  apply(record: R): R {
    const isKey = this.target === 'key';
    const sourceSchema = isKey ? record.keySchema : record.valueSchema;
    const sourceValue = isKey ? record.key : record.value;
    let targetSchema: Schema | null = null;
    let targetValue: unknown;

    if (sourceSchema === null) {
      if (sourceValue instanceof Map) {
        targetValue = new Map([[this.field, sourceValue]]);
      } else {
        const map: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
        map[this.field] = sourceValue;
        targetValue = map;
      }
    } else {
      targetSchema = this.schemaCache.get(sourceSchema) ?? null;
      if (targetSchema === null) {
        targetSchema = Schema.struct([{ name: this.field, schema: sourceSchema }]);
        this.schemaCache.set(sourceSchema, targetSchema);
      }
      targetValue = new Struct(targetSchema).put(this.field, sourceValue);
    }

    return isKey
      ? record.newRecord(
        record.topic, record.kafkaPartition, targetSchema, targetValue,
        record.valueSchema, record.value, record.timestamp, record.headers,
      )
      : record.newRecord(
        record.topic, record.kafkaPartition, record.keySchema, record.key,
        targetSchema, targetValue, record.timestamp, record.headers,
      );
  }

  close(): void {
    this.schemaCache = new WeakMap<Schema, Schema>();
  }

  [Symbol.dispose](): void {
    this.close();
  }
}

export class HoistFieldKey<R extends ConnectRecord<R>> extends HoistField<R> {
  constructor(config: Readonly<Record<string, unknown>> = {}) {
    super('key', config);
  }
}

export class HoistFieldValue<R extends ConnectRecord<R>> extends HoistField<R> {
  constructor(config: Readonly<Record<string, unknown>> = {}) {
    super('value', config);
  }
}
