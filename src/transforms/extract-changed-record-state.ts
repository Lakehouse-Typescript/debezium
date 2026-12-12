import { ConnectDataError, Schema, Struct } from '../connect/data.js';
import { Envelope } from '../connect/envelope.js';
import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';

export interface ExtractChangedRecordStateConfig {
  readonly 'header.changed.name'?: string | null;
  readonly 'header.unchanged.name'?: string | null;
}

export class ExtractChangedRecordState<R extends ConnectRecord<R>> implements Transformation<R> {
  private headerChangedName: string | null = null;
  private headerUnchangedName: string | null = null;
  private changedSchema: Schema | null = null;
  private unchangedSchema: Schema | null = null;

  configure(config: Readonly<Record<string, unknown>>): void {
    this.headerChangedName = optionalName(config, 'header.changed.name');
    this.headerUnchangedName = optionalName(config, 'header.unchanged.name');
    const optionalString = Schema.primitive('string', { optional: true });
    this.changedSchema = isNonBlank(this.headerChangedName)
      ? Schema.array(optionalString, { optional: true, name: this.headerChangedName })
      : null;
    this.unchangedSchema = isNonBlank(this.headerUnchangedName)
      ? Schema.array(optionalString, { optional: true, name: this.headerUnchangedName })
      : null;
  }

  apply(record: R): R {
    if (record.value === null || record.valueSchema === null || !Envelope.isEnvelopeSchema(record.valueSchema)) {
      return record;
    }
    if (!(record.value instanceof Struct)) {
      throw new ConnectDataError('ExtractChangedRecordState requires a schema-aware Debezium envelope value');
    }

    const after = record.value.get<unknown>('after');
    const before = record.value.get<unknown>('before');
    const changed: string[] = [];
    const unchanged: string[] = [];

    if (after !== null && before !== null) {
      const afterStruct = requireStruct(after, 'after');
      const beforeStruct = requireStruct(before, 'before');
      for (const field of afterStruct.schema.fields) {
        if (beforeStruct.schema.field(field.name) === undefined ||
          !deepEqual(afterStruct.get(field.name), beforeStruct.get(field.name))) {
          changed.push(field.name);
        } else {
          unchanged.push(field.name);
        }
      }
      for (const field of beforeStruct.schema.fields) {
        if (afterStruct.schema.field(field.name) === undefined) changed.push(field.name);
      }
    }

    const headers = [...record.headers];
    if (isNonBlank(this.headerChangedName)) {
      headers.push({ key: this.headerChangedName, schema: this.changedSchema, value: changed });
    }
    if (isNonBlank(this.headerUnchangedName)) {
      headers.push({ key: this.headerUnchangedName, schema: this.unchangedSchema, value: unchanged });
    }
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

function optionalName(config: Readonly<Record<string, unknown>>, name: string): string | null {
  if (!Object.hasOwn(config, name) || config[name] === null || config[name] === undefined) return null;
  const value = config[name];
  if (typeof value !== 'string') throw new ConnectDataError(`${name} must be a string`);
  return value;
}

function isNonBlank(value: string | null): value is string {
  return value !== null && value.trim().length > 0;
}

function requireStruct(value: unknown, name: string): Struct {
  if (!(value instanceof Struct)) throw new ConnectDataError(`Debezium envelope ${name} field must be a struct`);
  return value;
}

function deepEqual(left: unknown, right: unknown): boolean {
  if (Object.is(left, right)) return true;
  if (left instanceof Uint8Array && right instanceof Uint8Array) {
    return left.length === right.length && left.every((byte, index) => byte === right[index]);
  }
  if (left instanceof Date && right instanceof Date) return left.getTime() === right.getTime();
  if (left instanceof Struct && right instanceof Struct) {
    const leftEntries = left.entries();
    const rightEntries = right.entries();
    return leftEntries.length === rightEntries.length && leftEntries.every(([name, value]) => {
      const other = rightEntries.find(([otherName]) => otherName === name);
      return other !== undefined && deepEqual(value, other[1]);
    });
  }
  if (Array.isArray(left) && Array.isArray(right)) {
    return left.length === right.length && left.every((value, index) => deepEqual(value, right[index]));
  }
  if (left instanceof Map && right instanceof Map) {
    if (left.size !== right.size) return false;
    return [...left.entries()].every(([key, value]) => {
      for (const [otherKey, otherValue] of right) {
        if (deepEqual(key, otherKey)) return deepEqual(value, otherValue);
      }
      return false;
    });
  }
  if (isRecord(left) && isRecord(right)) {
    const leftKeys = Object.keys(left);
    const rightKeys = Object.keys(right);
    return leftKeys.length === rightKeys.length && leftKeys.every((key) =>
      Object.hasOwn(right, key) && deepEqual(left[key], right[key]));
  }
  return false;
}

function isRecord(value: unknown): value is Readonly<Record<string, unknown>> {
  return typeof value === 'object' && value !== null && !Array.isArray(value) && !(value instanceof Uint8Array);
}
