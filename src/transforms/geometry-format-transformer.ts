import { ConnectDataError, Struct, type Schema } from '../connect/data.js';
import { convertGeometryFormat, Geometry, type GeometryFormat } from '../connect/geometry.js';
import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';

/** Converts Debezium Geometry values between WKB and EWKB while retaining their schema. */
export class GeometryFormatTransformer<R extends ConnectRecord<R>> implements Transformation<R> {
  private format: GeometryFormat = 'wkb';

  constructor(config: Readonly<Record<string, unknown>> = {}) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    const configured = config['format'];
    if (configured === undefined) {
      this.format = 'wkb';
      return;
    }
    if (typeof configured !== 'string') {
      throw new ConnectDataError('format must be wkb or ewkb');
    }
    const normalized = configured.trim().toLowerCase();
    if (normalized !== 'wkb' && normalized !== 'ewkb') {
      throw new ConnectDataError('format must be wkb or ewkb');
    }
    this.format = normalized;
  }

  apply(record: R): R {
    if (record.value instanceof Struct) this.processStruct(record.value, record.value.schema);
    return record;
  }

  close(): void {}

  private processStruct(value: Struct, schema: Schema): void {
    for (const field of schema.fields) {
      if (!value.has(field.name)) continue;
      const member = value.get<unknown>(field.name);
      if (member !== null && field.schema.type === 'struct') {
        value.put(field.name, this.processField(member, field.schema));
      }
    }
  }

  private processField(value: unknown, schema: Schema): Struct {
    if (!(value instanceof Struct)) throw new ConnectDataError('Geometry format transformation requires struct values');
    if (schema.name === Geometry.LOGICAL_NAME) return this.processGeometry(value);
    this.processStruct(value, schema);
    return value;
  }

  private processGeometry(value: Struct): Struct {
    const wkb = value.get<unknown>(Geometry.WKB_FIELD);
    if (wkb === null) return value;
    if (!(wkb instanceof Uint8Array)) throw new ConnectDataError('Geometry WKB field must contain bytes');
    const srid = value.get<unknown>(Geometry.SRID_FIELD);
    if (srid !== null && typeof srid !== 'number') throw new ConnectDataError('Geometry SRID field must contain an integer or null');
    value.put(Geometry.WKB_FIELD, convertGeometryFormat(wkb, srid, this.format));
    return value;
  }
}
