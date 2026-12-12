import { Buffer } from 'node:buffer';
import { ConnectDataError, Schema, Struct } from './data.js';

const WKB_FIELD = 'wkb';
const SRID_FIELD = 'srid';
const EXTENSIONS_FIELD = 'extensions';
const GEOMETRY_LOGICAL_NAME = 'io.debezium.data.geometry.Geometry';
const GEOGRAPHY_LOGICAL_NAME = 'io.debezium.data.geometry.Geography';
const POINT_LOGICAL_NAME = 'io.debezium.data.geometry.Point';
const CIRCLE_LOGICAL_NAME = 'io.debezium.data.geometry.Circle';
const LINE_LOGICAL_NAME = 'io.debezium.data.geometry.Line';
const EWKB_SRID_FLAG = 0x2000_0000;

export type GeometryFormat = 'wkb' | 'ewkb';

/** Debezium's schema-aware representation of an OGC geometry value. */
export class Geometry {
  static readonly LOGICAL_NAME: string = GEOMETRY_LOGICAL_NAME;
  static readonly WKB_FIELD: string = WKB_FIELD;
  static readonly SRID_FIELD: string = SRID_FIELD;
  static readonly EXTENSIONS_FIELD: string = EXTENSIONS_FIELD;

  static schema(): Schema {
    return Schema.struct([
      { name: WKB_FIELD, schema: Schema.BYTES_SCHEMA },
      { name: SRID_FIELD, schema: Schema.primitive('int32', { optional: true }) },
      { name: EXTENSIONS_FIELD, schema: Schema.map(Schema.STRING_SCHEMA, Schema.STRING_SCHEMA, { optional: true }) },
    ], {
      name: GEOMETRY_LOGICAL_NAME,
      version: 2,
      doc: 'Geometry',
      optional: true,
    });
  }

  static createValue(
    schema: Schema,
    wkb: Uint8Array,
    srid: number | null = null,
    extensions?: Readonly<Record<string, string>> | ReadonlyMap<string, string> | null,
  ): Struct {
    if (schema.name !== GEOMETRY_LOGICAL_NAME) {
      throw new ConnectDataError(`Geometry values require schema ${GEOMETRY_LOGICAL_NAME}`);
    }
    const result = new Struct(schema).put(WKB_FIELD, wkb);
    if (srid !== null) result.put(SRID_FIELD, srid);
    if (extensions !== undefined && extensions !== null && sizeOf(extensions) > 0) {
      result.put(EXTENSIONS_FIELD, extensions);
    }
    return result;
  }
}

/** Debezium's schema-aware representation of a spherical geography value. */
export class Geography extends Geometry {
  static override readonly LOGICAL_NAME: string = GEOGRAPHY_LOGICAL_NAME;

  static override schema(): Schema {
    return Schema.struct([
      { name: WKB_FIELD, schema: Schema.BYTES_SCHEMA },
      { name: SRID_FIELD, schema: Schema.primitive('int32', { optional: true }) },
    ], {
      name: GEOGRAPHY_LOGICAL_NAME,
      version: 1,
      doc: 'Geography',
    });
  }

  static override createValue(
    schema: Schema,
    wkb: Uint8Array,
    srid: number | null = null,
    extensions?: Readonly<Record<string, string>> | ReadonlyMap<string, string> | null,
  ): Struct {
    if (extensions !== undefined && extensions !== null && sizeOf(extensions) > 0) {
      throw new ConnectDataError('Geography values do not support extensions');
    }
    if (schema.name !== GEOGRAPHY_LOGICAL_NAME) {
      throw new ConnectDataError(`Geography values require schema ${GEOGRAPHY_LOGICAL_NAME}`);
    }
    const result = new Struct(schema).put(WKB_FIELD, wkb);
    if (srid !== null) result.put(SRID_FIELD, srid);
    return result;
  }
}

/** Debezium's point representation, retaining coordinates alongside its WKB form. */
export class Point {
  static readonly LOGICAL_NAME = POINT_LOGICAL_NAME;
  static readonly X_FIELD = 'x';
  static readonly Y_FIELD = 'y';
  static readonly WKB_FIELD = WKB_FIELD;
  static readonly SRID_FIELD = SRID_FIELD;

  static schema(optional = false): Schema {
    return Schema.struct([
      { name: 'x', schema: Schema.FLOAT64_SCHEMA },
      { name: 'y', schema: Schema.FLOAT64_SCHEMA },
      { name: WKB_FIELD, schema: Schema.primitive('bytes', { optional: true }) },
      { name: SRID_FIELD, schema: Schema.primitive('int32', { optional: true }) },
    ], {
      name: POINT_LOGICAL_NAME,
      version: 1,
      doc: 'Geometry (POINT)',
      optional,
    });
  }

  static createValue(schema: Schema, x: number, y: number): Struct;
  static createValue(schema: Schema, wkb: Uint8Array, srid?: number | null): Struct;
  static createValue(schema: Schema, x: number, y: number, srid: number | null): Struct;
  static createValue(
    schema: Schema,
    coordinateOrWkb: number | Uint8Array,
    yOrSrid?: number | null,
    sridArgument: number | null = null,
  ): Struct {
    if (schema.name !== POINT_LOGICAL_NAME) {
      throw new ConnectDataError(`Point values require schema ${POINT_LOGICAL_NAME}`);
    }
    let x: number;
    let y: number;
    let wkb: Buffer;
    let srid: number | null;
    if (typeof coordinateOrWkb === 'number') {
      if (typeof yOrSrid !== 'number') throw new ConnectDataError('Point coordinates must be numbers');
      x = coordinateOrWkb;
      y = yOrSrid;
      srid = sridArgument;
      wkb = pointWkb(x, y);
    } else {
      wkb = Buffer.from(coordinateOrWkb);
      [x, y] = parseWkbPoint(wkb);
      srid = yOrSrid ?? null;
    }
    const result = new Struct(schema).put('x', x).put('y', y).put(WKB_FIELD, wkb);
    if (srid !== null) result.put(SRID_FIELD, srid);
    return result;
  }
}

/** Debezium's lossless representation of a PostgreSQL circle. */
export class Circle {
  static readonly LOGICAL_NAME = CIRCLE_LOGICAL_NAME;
  static readonly CENTER_FIELD = 'center';
  static readonly RADIUS_FIELD = 'radius';

  static schema(): Schema {
    return Schema.struct([
      { name: 'center', schema: Point.schema() },
      { name: 'radius', schema: Schema.FLOAT64_SCHEMA },
    ], {
      name: CIRCLE_LOGICAL_NAME,
      version: 1,
      doc: 'Geometry (CIRCLE)',
      optional: true,
    });
  }

  static createValue(schema: Schema, centerX: number, centerY: number, radius: number): Struct {
    if (schema.name !== CIRCLE_LOGICAL_NAME) {
      throw new ConnectDataError(`Circle values require schema ${CIRCLE_LOGICAL_NAME}`);
    }
    const centerSchema = schema.field('center')?.schema;
    if (centerSchema === undefined) throw new ConnectDataError('Circle schema is missing its center field');
    return new Struct(schema)
      .put('center', Point.createValue(centerSchema, centerX, centerY))
      .put('radius', radius);
  }
}

/** Debezium's lossless representation of a PostgreSQL infinite line. */
export class Line {
  static readonly LOGICAL_NAME = LINE_LOGICAL_NAME;
  static readonly A_FIELD = 'a';
  static readonly B_FIELD = 'b';
  static readonly C_FIELD = 'c';

  static schema(): Schema {
    return Schema.struct([
      { name: 'a', schema: Schema.FLOAT64_SCHEMA },
      { name: 'b', schema: Schema.FLOAT64_SCHEMA },
      { name: 'c', schema: Schema.FLOAT64_SCHEMA },
    ], {
      name: LINE_LOGICAL_NAME,
      version: 1,
      doc: 'Geometry (LINE)',
      optional: true,
    });
  }

  static createValue(schema: Schema, a: number, b: number, c: number): Struct {
    if (schema.name !== LINE_LOGICAL_NAME) {
      throw new ConnectDataError(`Line values require schema ${LINE_LOGICAL_NAME}`);
    }
    return new Struct(schema).put('a', a).put('b', b).put('c', c);
  }
}

function pointWkb(x: number, y: number): Buffer {
  const wkb = Buffer.allocUnsafe(21);
  wkb[0] = 1;
  wkb.writeUInt32LE(1, 1);
  wkb.writeDoubleLE(x, 5);
  wkb.writeDoubleLE(y, 13);
  return wkb;
}

function parseWkbPoint(wkb: Buffer): [number, number] {
  if (wkb.length !== 21 || (wkb[0] !== 0 && wkb[0] !== 1)) {
    throw new ConnectDataError(`Invalid WKB for a 2D point (length ${wkb.length})`);
  }
  const littleEndian = wkb[0] === 1;
  const type = littleEndian ? wkb.readUInt32LE(1) : wkb.readUInt32BE(1);
  if (type !== 1) throw new ConnectDataError(`Invalid WKB point type ${type}`);
  return littleEndian
    ? [wkb.readDoubleLE(5), wkb.readDoubleLE(13)]
    : [wkb.readDoubleBE(5), wkb.readDoubleBE(13)];
}

function sizeOf(value: Readonly<Record<string, string>> | ReadonlyMap<string, string>): number {
  return value instanceof Map ? value.size : Object.keys(value).length;
}

/** Swaps X/Y ordinates in a WKB or EWKB value while retaining byte order and dimensions. */
export function swapGeometryCoordinates(wkb: Uint8Array): Buffer {
  const bytes = Buffer.from(wkb);
  try {
    const end = swapWkbGeometry(bytes, 0);
    return bytes.subarray(0, end);
  } catch (error) {
    if (error instanceof ConnectDataError) {
      throw new ConnectDataError('Failed to swap EWKB/WKB coordinates', { cause: error });
    }
    throw new ConnectDataError('Failed to swap EWKB/WKB coordinates', { cause: error });
  }
}

/** Converts the top-level WKB header between WKB and EWKB while preserving the SRID value. */
export function convertGeometryFormat(wkb: Uint8Array, srid: number | null, target: GeometryFormat): Buffer {
  const bytes = Buffer.from(wkb);
  requireBytes(bytes, 0, 5);
  const byteOrder = bytes[0]!;
  if (byteOrder !== 0 && byteOrder !== 1) throw new ConnectDataError('Invalid WKB byte order');
  const littleEndian = byteOrder === 1;
  const type = readUInt32(bytes, 1, littleEndian);
  const isExtended = (type & EWKB_SRID_FLAG) !== 0;

  if (target === 'ewkb') {
    if (isExtended || srid === null) return bytes;
    const converted = Buffer.alloc(bytes.length + 4);
    bytes.copy(converted, 0, 0, 5);
    writeUInt32(converted, 1, type | EWKB_SRID_FLAG, littleEndian);
    if (littleEndian) converted.writeInt32LE(srid, 5);
    else converted.writeInt32BE(srid, 5);
    bytes.copy(converted, 9, 5);
    return converted;
  }

  if (!isExtended) return bytes;
  requireBytes(bytes, 5, 4);
  const converted = Buffer.alloc(bytes.length - 4);
  bytes.copy(converted, 0, 0, 5);
  writeUInt32(converted, 1, type & ~EWKB_SRID_FLAG, littleEndian);
  bytes.copy(converted, 5, 9);
  return converted;
}

function swapWkbGeometry(bytes: Buffer, offset: number): number {
  requireBytes(bytes, offset, 5);
  const byteOrder = bytes[offset]!;
  if (byteOrder !== 0 && byteOrder !== 1) throw new ConnectDataError('Invalid WKB byte order');
  const littleEndian = byteOrder === 1;
  let position = offset + 1;
  const type = readUInt32(bytes, position, littleEndian);
  position += 4;
  const hasZ = (type & 0x8000_0000) !== 0;
  const hasM = (type & 0x4000_0000) !== 0;
  const stride = 2 + Number(hasZ) + Number(hasM);
  if ((type & 0x2000_0000) !== 0) {
    requireBytes(bytes, position, 4);
    position += 4;
  }

  switch (type & 0xff) {
    case 1:
      swapCoordinates(bytes, position, 1, stride);
      return position + stride * 8;
    case 2: {
      const count = readCount(bytes, position, littleEndian, stride);
      position += 4;
      swapCoordinates(bytes, position, count, stride);
      return position + count * stride * 8;
    }
    case 3: {
      const ringCount = readCount(bytes, position, littleEndian, 4);
      position += 4;
      for (let ring = 0; ring < ringCount; ring++) {
        const pointCount = readCount(bytes, position, littleEndian, stride);
        position += 4;
        swapCoordinates(bytes, position, pointCount, stride);
        position += pointCount * stride * 8;
      }
      return position;
    }
    case 4:
    case 5:
    case 6:
    case 7: {
      const geometryCount = readCount(bytes, position, littleEndian, 5);
      position += 4;
      for (let geometry = 0; geometry < geometryCount; geometry++) {
        position = swapWkbGeometry(bytes, position);
      }
      return position;
    }
    default:
      throw new ConnectDataError(`Invalid WKB geometry type ${type & 0xff}`);
  }
}

function readCount(bytes: Buffer, offset: number, littleEndian: boolean, minimumBytesPerItem: number): number {
  const count = readUInt32(bytes, offset, littleEndian);
  const available = bytes.length - offset - 4;
  if (count > 0x7fff_ffff || count > Math.floor(available / minimumBytesPerItem)) {
    throw new ConnectDataError('Invalid WKB element count');
  }
  return count;
}

function readUInt32(bytes: Buffer, offset: number, littleEndian: boolean): number {
  requireBytes(bytes, offset, 4);
  return littleEndian ? bytes.readUInt32LE(offset) : bytes.readUInt32BE(offset);
}

function writeUInt32(bytes: Buffer, offset: number, value: number, littleEndian: boolean): void {
  if (littleEndian) bytes.writeUInt32LE(value, offset);
  else bytes.writeUInt32BE(value, offset);
}

function swapCoordinates(bytes: Buffer, offset: number, count: number, stride: number): void {
  const coordinateBytes = stride * 8;
  requireBytes(bytes, offset, count * coordinateBytes);
  for (let index = 0; index < count; index++) {
    const point = offset + index * coordinateBytes;
    const x = Buffer.from(bytes.subarray(point, point + 8));
    bytes.copy(bytes, point, point + 8, point + 16);
    x.copy(bytes, point + 8);
  }
}

function requireBytes(bytes: Buffer, offset: number, length: number): void {
  if (!Number.isSafeInteger(offset) || !Number.isSafeInteger(length) || offset < 0 || length < 0 ||
    offset > bytes.length - length) {
    throw new ConnectDataError('Truncated WKB geometry');
  }
}
