import { ConnectDataError, Struct, type Schema } from '../connect/data.js';
import { Geometry, swapGeometryCoordinates } from '../connect/geometry.js';
import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';

const DEFAULT_SRIDS = [4326, 3857, 4269] as const;

/** Swaps X/Y coordinates for Debezium Geometry fields with configured SRIDs. */
export class SwapGeometryCoordinates<R extends ConnectRecord<R>> implements Transformation<R> {
  private srids: ReadonlySet<number> = new Set(DEFAULT_SRIDS);

  constructor(config: Readonly<Record<string, unknown>> = {}) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    const value = config['srids'];
    if (value === undefined) {
      this.srids = new Set(DEFAULT_SRIDS);
      return;
    }
    if (typeof value !== 'string') throw new ConnectDataError('srids must be a comma-separated list of integers');
    const entries = value.trim().length === 0 ? [] : value.split(',').map((entry) => entry.trim());
    const srids = entries.map((entry) => {
      if (!/^-?\d+$/.test(entry)) throw new ConnectDataError(`Invalid geometry SRID ${JSON.stringify(entry)}`);
      const parsed = Number(entry);
      if (!Number.isInteger(parsed) || parsed < -2_147_483_648 || parsed > 2_147_483_647) {
        throw new ConnectDataError(`Geometry SRID ${JSON.stringify(entry)} must fit a signed 32-bit integer`);
      }
      return parsed;
    });
    this.srids = new Set(srids);
  }

  apply(record: R): R {
    if (record.value instanceof Struct) this.processValue(record.value, record.value.schema);
    return record;
  }

  close(): void {}

  private processValue(value: unknown, schema: Schema): unknown {
    if (value === null) return null;
    switch (schema.type) {
      case 'struct': {
        if (!(value instanceof Struct)) throw new ConnectDataError('Struct schema requires a Struct value');
        if (schema.name === Geometry.LOGICAL_NAME) return this.processGeometry(value);
        for (const field of schema.fields) {
          if (!value.has(field.name)) continue;
          const member = value.get<unknown>(field.name);
          if (member !== null) value.put(field.name, this.processValue(member, field.schema));
        }
        return value;
      }
      case 'array':
        return Array.isArray(value)
          ? value.map((member) => member === null ? null : this.processValue(member, schema.valueSchema!))
          : value;
      case 'map':
        return this.processMap(value, schema.keySchema!, schema.valueSchema!);
      default:
        return value;
    }
  }

  private processGeometry(value: Struct): Struct {
    const srid = value.get<unknown>(Geometry.SRID_FIELD);
    if (srid === null || typeof srid !== 'number' || !this.srids.has(srid)) return value;
    const wkb = value.get<unknown>(Geometry.WKB_FIELD);
    if (!(wkb instanceof Uint8Array)) throw new ConnectDataError('Geometry WKB field must contain bytes');
    value.put(Geometry.WKB_FIELD, swapGeometryCoordinates(wkb));
    return value;
  }

  private processMap(value: unknown, keySchema: Schema, valueSchema: Schema): unknown {
    if (value instanceof Map) {
      const result = new Map<unknown, unknown>();
      for (const [key, member] of value) {
        result.set(this.processValue(key, keySchema), member === null ? null : this.processValue(member, valueSchema));
      }
      return result;
    }
    if (keySchema.type === 'string' && isRecord(value)) {
      return Object.fromEntries(Object.entries(value).map(([key, member]) => [
        this.processValue(key, keySchema),
        member === null ? null : this.processValue(member, valueSchema),
      ]));
    }
    return value;
  }
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value) && !(value instanceof Uint8Array);
}
