const GEOMETRY_NUMBER_PATTERN = '(?:NaN|[+-]?Infinity|[+-]?(?:\\d+(?:\\.\\d*)?|\\.\\d+)(?:[eE][+-]?\\d+)?)';
const GEOMETRY_PAIR_PATTERN = '\\(\\s*(' + GEOMETRY_NUMBER_PATTERN + ')\\s*,\\s*(' +
  GEOMETRY_NUMBER_PATTERN + ')\\s*\\)';

interface GeometryPoint {
  readonly x: number;
  readonly y: number;
}

export function postgresPostgisGeometryBinaryValue(value: Buffer): {
  wkb: Buffer;
  srid: number | null;
} | null {
  if (value.length < 5 || (value[0] !== 0 && value[0] !== 1)) return null;
  const littleEndian = value[0] === 1;
  const type = littleEndian ? value.readUInt32LE(1) : value.readUInt32BE(1);
  const hasSrid = (type & 0x20000000) !== 0;
  if (hasSrid && value.length < 9) return null;

  return {
    wkb: value,
    srid: hasSrid
      ? (littleEndian ? value.readInt32LE(5) : value.readInt32BE(5))
      : null,
  };
}

export function postgresPostgisGeometryTextValue(value: string): {
  wkb: Buffer;
  srid: number | null;
} | null {
  const hex = value.trim();
  if (hex.length % 2 !== 0 || !/^[0-9a-fA-F]+$/.test(hex)) return null;
  return postgresPostgisGeometryBinaryValue(Buffer.from(hex, 'hex'));
}

export function postgresGeometryBinaryValue(typeOid: number, value: Buffer): unknown | null {
  switch (typeOid) {
    case 600:
      return value.length === 16
        ? pointValue(value.readDoubleBE(0), value.readDoubleBE(8))
        : null;
    case 601: {
      const points = binaryGeometryPoints(value, 0, 2);
      return points === null ? null : geometryValue(lineStringWkb(points), 'lseg');
    }
    case 602: {
      if (value.length < 5) return null;
      const closed = value[0] !== 0;
      const count = value.readInt32BE(1);
      const points = binaryGeometryPoints(value, 5, count);
      if (points === null || count < 1) return null;
      return geometryValue(lineStringWkb(points), 'path', closed);
    }
    case 603: {
      if (value.length !== 32) return null;
      const high = { x: value.readDoubleBE(0), y: value.readDoubleBE(8) };
      const low = { x: value.readDoubleBE(16), y: value.readDoubleBE(24) };
      return geometryValue(polygonWkb([
        high,
        { x: high.x, y: low.y },
        low,
        { x: low.x, y: high.y },
        high,
      ]), 'box');
    }
    case 604: {
      if (value.length < 4) return null;
      const count = value.readInt32BE(0);
      const points = binaryGeometryPoints(value, 4, count);
      if (points === null || count < 1) return null;
      return geometryValue(polygonWkb(closeGeometryRing(points)), 'polygon');
    }
    case 628:
      return value.length === 24
        ? lineValue(value.readDoubleBE(0), value.readDoubleBE(8), value.readDoubleBE(16))
        : null;
    case 718:
      return value.length === 24
        ? circleValue(value.readDoubleBE(0), value.readDoubleBE(8), value.readDoubleBE(16))
        : null;
    default:
      return null;
  }
}

export function postgresGeometryTextValue(typeOid: number, value: string): unknown | null {
  const source = value.trim();
  if (typeOid === 628) return lineTextValue(source);
  if (typeOid === 718) return circleTextValue(source);
  const points = textGeometryPoints(source);
  if (points === null) return null;

  switch (typeOid) {
    case 600:
      return points.length === 1 && new RegExp('^\\s*' + GEOMETRY_PAIR_PATTERN + '\\s*$').test(source)
        ? pointValue(points[0]!.x, points[0]!.y)
        : null;
    case 601:
      return points.length === 2 && source.startsWith('[') && source.endsWith(']')
        ? geometryValue(lineStringWkb(points), 'lseg')
        : null;
    case 602: {
      if (points.length < 1) return null;
      const open = source.startsWith('[') && source.endsWith(']');
      const closed = source.startsWith('((') && source.endsWith('))');
      return open || closed
        ? geometryValue(lineStringWkb(points), 'path', closed)
        : null;
    }
    case 603:
      return points.length === 2 && new RegExp(
        '^\\s*' + GEOMETRY_PAIR_PATTERN + '\\s*,\\s*' + GEOMETRY_PAIR_PATTERN + '\\s*$',
      ).test(source)
        ? geometryValue(boxWkb(points[0]!, points[1]!), 'box')
        : null;
    case 604:
      return points.length >= 1 && source.startsWith('((') && source.endsWith('))')
        ? geometryValue(polygonWkb(closeGeometryRing(points)), 'polygon')
        : null;
    default:
      return null;
  }
}

function lineTextValue(source: string): unknown | null {
  const line = new RegExp(
    '^\\s*\\{\\s*(' + GEOMETRY_NUMBER_PATTERN + ')\\s*,\\s*(' +
      GEOMETRY_NUMBER_PATTERN + ')\\s*,\\s*(' + GEOMETRY_NUMBER_PATTERN + ')\\s*\\}\\s*$',
  ).exec(source);
  return line === null
    ? null
    : lineValue(parseGeometryNumber(line[1]!), parseGeometryNumber(line[2]!), parseGeometryNumber(line[3]!));
}

function circleTextValue(source: string): unknown | null {
  const circle = new RegExp(
    '^\\s*<\\s*\\(\\s*(' + GEOMETRY_NUMBER_PATTERN + ')\\s*,\\s*(' +
      GEOMETRY_NUMBER_PATTERN + ')\\s*\\)\\s*,\\s*(' + GEOMETRY_NUMBER_PATTERN + ')\\s*>\\s*$',
  ).exec(source);
  return circle === null
    ? null
    : circleValue(
      parseGeometryNumber(circle[1]!),
      parseGeometryNumber(circle[2]!),
      parseGeometryNumber(circle[3]!),
    );
}

function binaryGeometryPoints(value: Buffer, offset: number, count: number): GeometryPoint[] | null {
  if (count < 0 || value.length !== offset + count * 16) return null;
  const points: GeometryPoint[] = [];
  for (let index = 0; index < count; index++) {
    const position = offset + index * 16;
    points.push({
      x: value.readDoubleBE(position),
      y: value.readDoubleBE(position + 8),
    });
  }
  return points;
}

function textGeometryPoints(source: string): GeometryPoint[] | null {
  const matches = [...source.matchAll(new RegExp(GEOMETRY_PAIR_PATTERN, 'g'))];
  const remaining = source.replace(new RegExp(GEOMETRY_PAIR_PATTERN, 'g'), '');
  if ([...remaining].some((character) => !' \\t\\r\\n,()[]<>'.includes(character))) return null;
  const points: GeometryPoint[] = [];
  for (const match of matches) {
    const x = match[1];
    const y = match[2];
    if (x === undefined || y === undefined) return null;
    points.push({ x: parseGeometryNumber(x), y: parseGeometryNumber(y) });
  }
  return points;
}

function parseGeometryNumber(source: string): number {
  return Number(source);
}

function geometryFloatValue(value: number): number | string {
  if (Number.isNaN(value)) return 'NaN';
  if (value === Number.POSITIVE_INFINITY) return 'Infinity';
  if (value === Number.NEGATIVE_INFINITY) return '-Infinity';
  return value;
}

function pointValue(x: number, y: number): { x: number | string; y: number | string } {
  return { x: geometryFloatValue(x), y: geometryFloatValue(y) };
}

function lineValue(
  a: number,
  b: number,
  c: number,
): { a: number | string; b: number | string; c: number | string } {
  return {
    a: geometryFloatValue(a),
    b: geometryFloatValue(b),
    c: geometryFloatValue(c),
  };
}

function circleValue(
  x: number,
  y: number,
  radius: number,
): { center: ReturnType<typeof pointValue>; radius: number | string } {
  return { center: pointValue(x, y), radius: geometryFloatValue(radius) };
}

function geometryValue(wkb: Buffer, type: string, closed?: boolean): {
  wkb: Buffer;
  srid: null;
  extensions: Record<string, string>;
} {
  const extensions: Record<string, string> = { type };
  if (closed !== undefined) extensions.closed = String(closed);
  return { wkb, srid: null, extensions };
}

function boxWkb(first: GeometryPoint, second: GeometryPoint): Buffer {
  return polygonWkb([
    first,
    { x: first.x, y: second.y },
    second,
    { x: second.x, y: first.y },
    first,
  ]);
}

function closeGeometryRing(points: readonly GeometryPoint[]): GeometryPoint[] {
  const ring = [...points];
  const first = ring[0];
  const last = ring.at(-1);
  if (ring.length >= 2 && first !== undefined && last !== undefined &&
      (first.x !== last.x || first.y !== last.y)) {
    ring.push(first);
  }
  return ring;
}

function lineStringWkb(points: readonly GeometryPoint[]): Buffer {
  const value = Buffer.allocUnsafe(9 + points.length * 16);
  value[0] = 1;
  value.writeUInt32LE(2, 1);
  value.writeUInt32LE(points.length, 5);
  writeWkbPoints(value, points, 9);
  return value;
}

function polygonWkb(ring: readonly GeometryPoint[]): Buffer {
  const value = Buffer.allocUnsafe(13 + ring.length * 16);
  value[0] = 1;
  value.writeUInt32LE(3, 1);
  value.writeUInt32LE(1, 5);
  value.writeUInt32LE(ring.length, 9);
  writeWkbPoints(value, ring, 13);
  return value;
}

function writeWkbPoints(value: Buffer, points: readonly GeometryPoint[], offset: number): void {
  for (let index = 0; index < points.length; index++) {
    const point = points[index]!;
    const position = offset + index * 16;
    value.writeDoubleLE(point.x, position);
    value.writeDoubleLE(point.y, position + 8);
  }
}
