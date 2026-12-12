import { ConnectDataError, Struct } from '../connect/data.js';
import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';

export type SchemaChangeEventType = 'CREATE' | 'ALTER' | 'DROP' | 'TRUNCATE' | 'DATABASE';

const SCHEMA_CHANGE_TYPES = new Set<SchemaChangeEventType>(['CREATE', 'ALTER', 'DROP', 'TRUNCATE', 'DATABASE']);
const SCHEMA_CHANGE_VALUE_NAME = 'SchemaChangeValue';

export class SchemaChangeEventFilter<R extends ConnectRecord<R>> implements Transformation<R> {
  private excludedTypes = new Set<SchemaChangeEventType>();

  constructor(config: Readonly<Record<string, unknown>> = {}) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    const raw = config['schema.change.event.exclude.list'];
    if (raw === undefined || raw === null) {
      throw new ConnectDataError('schema.change.event.exclude.list is required');
    }
    const values = typeof raw === 'string'
      ? raw.split(',').map((value) => value.trim())
      : Array.isArray(raw) && raw.every((value) => typeof value === 'string')
        ? raw.map((value) => value.trim())
        : null;
    if (values === null || values.length === 0 || values.some((value) => value.length === 0)) {
      throw new ConnectDataError('schema.change.event.exclude.list must contain comma-separated event types');
    }
    const excluded = new Set<SchemaChangeEventType>();
    for (const value of values) {
      if (!SCHEMA_CHANGE_TYPES.has(value as SchemaChangeEventType)) {
        throw new ConnectDataError(`Unknown schema change event type ${value}`);
      }
      excluded.add(value as SchemaChangeEventType);
    }
    this.excludedTypes = excluded;
  }

  apply(record: R): R | null {
    if (record.value === null || !record.valueSchema?.name?.includes(SCHEMA_CHANGE_VALUE_NAME)) return record;
    if (!(record.value instanceof Struct)) {
      throw new ConnectDataError('SchemaChangeEventFilter requires a struct schema change value');
    }
    const tableChanges = record.value.get<unknown>('tableChanges');
    if (tableChanges === null) return null;
    if (!Array.isArray(tableChanges)) {
      throw new ConnectDataError('Schema change tableChanges field must be an array');
    }
    let eventType: string;
    if (tableChanges.length === 0) {
      eventType = 'DATABASE';
    } else {
      const firstChange = tableChanges[0];
      const value = firstChange instanceof Struct
        ? firstChange.get<unknown>('type')
        : isRecord(firstChange) ? firstChange.type : null;
      if (typeof value !== 'string') throw new ConnectDataError('Schema change entry is missing its type');
      eventType = value;
    }
    return this.excludedTypes.has(eventType as SchemaChangeEventType) ? null : record;
  }

  close(): void {}
}

function isRecord(value: unknown): value is Readonly<Record<string, unknown>> {
  return typeof value === 'object' && value !== null && !Array.isArray(value) && !(value instanceof Uint8Array);
}
