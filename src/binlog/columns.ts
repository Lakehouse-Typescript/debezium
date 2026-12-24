import { ConnectDataError, Schema, SchemaBuilder } from '../connect/data.js';
import { decimalSchema } from '../connect/decimal.js';
import { Geometry, Point } from '../connect/geometry.js';
import type { SchemaChangeColumn } from '../connect/schema-change.js';
import { temporalConversion, type TemporalPrecisionMode } from '../relational/temporal-precision.js';
import { isUnsignedColumn, mysqlColumnLength, mysqlColumnScale, mysqlDataTypeName, parseEnumValues } from './table-schema.js';

export type BinlogDecimalHandlingMode = 'precise' | 'double' | 'string';
export type BinlogBigintUnsignedHandlingMode = 'precise' | 'long';
export type BinlogBinaryHandlingMode = 'bytes' | 'base64' | 'base64-url-safe' | 'hex';

export interface BinlogColumnTypeOptions {
  readonly timePrecisionMode: TemporalPrecisionMode;
  readonly decimalHandlingMode: BinlogDecimalHandlingMode;
  readonly bigintUnsignedHandlingMode: BinlogBigintUnsignedHandlingMode;
  readonly binaryHandlingMode: BinlogBinaryHandlingMode;
}

export interface BinlogColumnType {
  readonly schema: Schema;
  /** Converts a non-null value as the binlog client or mysql2 delivers it. */
  readonly convert: (value: unknown) => unknown;
}

type Conversion = (value: unknown) => unknown;

const GEOMETRY_TYPES = new Set([
  'geometry', 'linestring', 'polygon', 'multipoint', 'multilinestring', 'multipolygon', 'geomcollection', 'geometrycollection',
]);

export function isGeometryColumn(column: SchemaChangeColumn): boolean {
  return column.typeName === 'point' || GEOMETRY_TYPES.has(column.typeName);
}

/** Maps a MySQL or MariaDB column to Debezium's schema for it and the conversion of its values. */
export function binlogColumnType(column: SchemaChangeColumn, options: BinlogColumnTypeOptions): BinlogColumnType {
  const type = plainColumnType(column, options);
  const temporal = temporalConversion(type.schema, options.timePrecisionMode);
  const convert: Conversion = temporal === null ? type.convert : (value) => {
    const converted = type.convert(value);
    return converted === null ? null : temporal.convert(converted, column.optional === false);
  };
  const schema = temporal?.schema ?? type.schema;
  // A default on an optional field would replace explicit nulls in consumers, so only required fields carry one.
  if (column.optional !== false || column.defaultValueExpression == null) return { schema, convert };
  const defaultValue = convertDefault(column, convert);
  return defaultValue === undefined ? { schema, convert } : { schema: SchemaBuilder.from(schema).defaultValue(defaultValue).build(), convert };
}

function convertDefault(column: SchemaChangeColumn, convert: Conversion): unknown {
  const text = column.defaultValueExpression!;
  try {
    // The time of the insert cannot be known from the schema; Debezium uses the epoch for it.
    if (/^CURRENT_TIMESTAMP(?:\(\d\))?$/i.test(text) && (column.typeName === 'timestamp' || column.typeName === 'datetime')) {
      return convert('1970-01-01 00:00:00');
    }
    if (column.typeName === 'bit') return convert(bitBytes(text, mysqlColumnLength(column.typeExpression ?? '') ?? 1));
    if (column.typeName === 'binary' || column.typeName === 'varbinary') {
      const bytes = Buffer.from(text.replace(/^0x/i, ''), 'hex');
      const width = column.typeName === 'binary' ? mysqlColumnLength(column.typeExpression ?? '') ?? 1 : bytes.length;
      return convert(Buffer.concat([bytes, Buffer.alloc(Math.max(0, width - bytes.length))]));
    }
    return convert(text) ?? undefined;
  } catch (error) {
    // A default the server accepts but this mapping cannot express is left out rather than stopping capture.
    if (error instanceof ConnectDataError) return undefined;
    throw error;
  }
}

function bitBytes(text: string, bits: number): Buffer {
  const value = BigInt(`0b${/^b'([01]+)'$/i.exec(text)?.[1] ?? '0'}`);
  const size = Math.ceil(bits / 8);
  return Buffer.from(value.toString(16).padStart(size * 2, '0'), 'hex');
}

function plainColumnType(column: SchemaChangeColumn, options: BinlogColumnTypeOptions): BinlogColumnType {
  const optional = column.optional ?? true;
  const columnType = column.typeExpression ?? column.typeName;
  const typeName = mysqlDataTypeName(columnType);
  const unsigned = isUnsignedColumn(columnType);
  const schemaOptions = { optional };
  const invalid = (what: string): ConnectDataError => new ConnectDataError(`Invalid ${what} value for column ${column.name}`);

  switch (typeName) {
    case 'tinyint':
    case 'smallint':
    case 'mediumint':
    case 'int':
    case 'bigint': {
      if (typeName === 'bigint' && unsigned && options.bigintUnsignedHandlingMode === 'precise') {
        return { schema: decimalSchema(0, schemaOptions), convert: (value) => decimalBytes(textOf(value), 0) };
      }
      const wide = typeName === 'bigint' || (typeName === 'int' && unsigned);
      if (wide) {
        return {
          schema: Schema.primitive('int64', schemaOptions),
          // BIGINT UNSIGNED values from 2^63 wrap around, as in Debezium's `long` mode.
          convert: (value) => BigInt.asIntN(64, BigInt(integerText(value, invalid))),
        };
      }
      const small = typeName === 'tinyint' || (typeName === 'smallint' && !unsigned);
      return {
        schema: Schema.primitive(small ? 'int16' : 'int32', schemaOptions),
        convert: (value) => typeof value === 'number' ? value : Number(integerText(value, invalid)),
      };
    }
    case 'float': {
      // FLOAT(M,D) is a double in Debezium; the stored value is a 32-bit float either way.
      const kind = mysqlColumnScale(columnType) === null ? 'float32' : 'float64';
      return { schema: Schema.primitive(kind, schemaOptions), convert: (value) => shortestFloat(numberOf(value, invalid)) };
    }
    case 'double':
      return { schema: Schema.primitive('float64', schemaOptions), convert: (value) => numberOf(value, invalid) };
    case 'decimal': {
      if (options.decimalHandlingMode === 'string') {
        return { schema: Schema.primitive('string', schemaOptions), convert: textOf };
      }
      if (options.decimalHandlingMode === 'double') {
        return { schema: Schema.primitive('float64', schemaOptions), convert: (value) => numberOf(value, invalid) };
      }
      const scale = mysqlColumnScale(columnType) ?? 0;
      const precision = mysqlColumnLength(columnType);
      return {
        schema: decimalSchema(scale, precision === null ? schemaOptions : { optional, precision }),
        convert: (value) => decimalBytes(textOf(value), scale),
      };
    }
    case 'bit': {
      const bits = mysqlColumnLength(columnType) ?? 1;
      if (bits === 1) {
        return { schema: Schema.primitive('boolean', schemaOptions), convert: (value) => bytesOf(value, invalid).some((byte) => byte !== 0) };
      }
      return {
        schema: Schema.primitive('bytes', {
          name: 'io.debezium.data.Bits', version: 1, optional, parameters: { length: String(bits) },
        }),
        // The server stores the most significant byte first; Bits puts the least significant one first.
        convert: (value) => Buffer.from(bytesOf(value, invalid)).reverse(),
      };
    }
    case 'date':
      return { schema: semantic('int32', 'io.debezium.time.Date', optional), convert: (value) => dateToEpochDays(textOf(value), optional) };
    case 'time':
      return { schema: semantic('int64', 'io.debezium.time.MicroTime', optional), convert: (value) => timeToMicros(textOf(value)) };
    case 'datetime': {
      const micros = (value: unknown): bigint | null => dateTimeToMicros(textOf(value), optional);
      if ((mysqlColumnLength(columnType) ?? 0) > 3) {
        return { schema: semantic('int64', 'io.debezium.time.MicroTimestamp', optional), convert: micros };
      }
      return {
        schema: semantic('int64', 'io.debezium.time.Timestamp', optional),
        convert: (value) => {
          const result = micros(value);
          return result === null ? null : result / 1_000n;
        },
      };
    }
    case 'timestamp': {
      const precision = mysqlColumnLength(columnType) ?? 0;
      return {
        schema: semantic('string', 'io.debezium.time.ZonedTimestamp', optional),
        convert: (value) => zonedTimestamp(textOf(value), precision, optional),
      };
    }
    case 'year':
      return {
        schema: semantic('int32', 'io.debezium.time.Year', optional),
        // The binlog client adds 1900 to every stored value, including the 0 that stands for the year 0000.
        convert: (value) => {
          const year = numberOf(value, invalid);
          return year === 1900 ? 0 : year;
        },
      };
    case 'enum':
    case 'set': {
      const allowed = (parseEnumValues(columnType) ?? []).join(',');
      return {
        schema: Schema.primitive('string', {
          name: typeName === 'enum' ? 'io.debezium.data.Enum' : 'io.debezium.data.EnumSet',
          version: 1,
          optional,
          parameters: { allowed },
        }),
        convert: textOf,
      };
    }
    case 'json':
      return {
        schema: semantic('string', 'io.debezium.data.Json', optional),
        convert: (value) => typeof value === 'string' ? value : JSON.stringify(value),
      };
    case 'binary':
    case 'varbinary':
    case 'tinyblob':
    case 'blob':
    case 'mediumblob':
    case 'longblob':
      return binaryType(options.binaryHandlingMode, optional, invalid);
    case 'vector':
      return {
        schema: Schema.array(Schema.FLOAT32_SCHEMA, { name: 'io.debezium.data.FloatVector', version: 1, optional }),
        convert: (value) => vectorValues(bytesOf(value, invalid)),
      };
    case 'point': {
      const schema = Point.schema(optional);
      return {
        schema,
        convert: (value) => {
          const { srid, wkb } = splitGeometry(bytesOf(value, invalid));
          return Point.createValue(schema, wkb, srid);
        },
      };
    }
    default: {
      if (!GEOMETRY_TYPES.has(typeName)) return { schema: Schema.primitive('string', schemaOptions), convert: textOf };
      const geometry = Geometry.schema();
      const schema = optional ? geometry : geometry.withOptional(false);
      return {
        schema,
        convert: (value) => {
          const { srid, wkb } = splitGeometry(bytesOf(value, invalid));
          return Geometry.createValue(schema, wkb, srid);
        },
      };
    }
  }
}

function semantic(type: 'int32' | 'int64' | 'string', name: string, optional: boolean): Schema {
  return Schema.primitive(type, { name, version: 1, optional });
}

function binaryType(
  mode: BinlogBinaryHandlingMode,
  optional: boolean,
  invalid: (what: string) => ConnectDataError,
): BinlogColumnType {
  if (mode === 'bytes') {
    return { schema: Schema.primitive('bytes', { optional }), convert: (value) => bytesOf(value, invalid) };
  }
  const encoding = mode === 'base64-url-safe' ? 'base64url' : mode;
  return {
    schema: Schema.primitive('string', { optional }),
    convert: (value) => {
      const text = bytesOf(value, invalid).toString(encoding);
      // Java's URL-safe encoder keeps the padding that Node leaves out.
      return mode === 'base64-url-safe' ? text.padEnd(Math.ceil(text.length / 4) * 4, '=') : text;
    },
  };
}

function textOf(value: unknown): string {
  if (typeof value === 'string') return value;
  return value instanceof Uint8Array ? Buffer.from(value).toString('utf8') : String(value);
}

function bytesOf(value: unknown, invalid: (what: string) => ConnectDataError): Buffer {
  // A copy, so that a record does not keep the whole network buffer alive.
  if (value instanceof Uint8Array) return Buffer.from(value);
  if (typeof value === 'string') return Buffer.from(value, 'utf8');
  throw invalid('binary');
}

function integerText(value: unknown, invalid: (what: string) => ConnectDataError): string {
  const text = String(value);
  if (!/^-?\d+$/.test(text) || (typeof value === 'number' && !Number.isSafeInteger(value))) throw invalid('integer');
  return text;
}

function numberOf(value: unknown, invalid: (what: string) => ConnectDataError): number {
  const number = typeof value === 'number' ? value : Number(textOf(value));
  if (!Number.isFinite(number)) throw invalid('numeric');
  return number;
}

/** Gives the shortest decimal that names the same 32-bit float, as Java prints it: 1.1 instead of 1.100000023841858. */
export function shortestFloat(value: number): number {
  const single = Math.fround(value);
  for (let digits = 6; digits < 9; digits++) {
    const candidate = Number(single.toPrecision(digits));
    if (Math.fround(candidate) === single) return candidate;
  }
  return Number(single.toPrecision(9));
}

function splitGeometry(bytes: Buffer): { readonly srid: number | null; readonly wkb: Buffer } {
  if (bytes.length < 9) throw new ConnectDataError('Invalid MySQL geometry value');
  const srid = bytes.readInt32LE(0);
  return { srid: srid === 0 ? null : srid, wkb: bytes.subarray(4) };
}

function vectorValues(bytes: Buffer): readonly number[] {
  if (bytes.length % 4 !== 0) throw new ConnectDataError('Invalid MySQL VECTOR value');
  return Array.from({ length: bytes.length / 4 }, (_value, index) => shortestFloat(bytes.readFloatLE(index * 4)));
}

export function decimalBytes(input: string, scale: number): Buffer {
  const match = /^([+-]?)(\d+)(?:\.(\d*))?$/.exec(input.trim());
  if (match === null) throw new ConnectDataError('Invalid exact decimal value ' + input);
  const fraction = match[3] ?? '';
  if (fraction.length > scale && /[1-9]/.test(fraction.slice(scale))) {
    throw new ConnectDataError('Decimal value has more fractional digits than its schema scale');
  }
  const digits = BigInt(match[2] + fraction.slice(0, scale).padEnd(scale, '0'));
  return signedIntegerBytes(match[1] === '-' ? -digits : digits);
}

function signedIntegerBytes(value: bigint): Buffer {
  let length = 1;
  while (BigInt.asIntN(length * 8, value) !== value) length++;
  const hex = BigInt.asUintN(length * 8, value).toString(16).padStart(length * 2, '0');
  return Buffer.from(hex, 'hex');
}

/**
 * Milliseconds since the epoch of a date the calendar has, or null for the zero and invalid dates that MySQL can store,
 * such as 0000-00-00, 2024-02-00, or 2024-02-30.
 */
function calendarMillis(year: number, month: number, day: number): number | null {
  const date = new Date(0);
  date.setUTCFullYear(year, month - 1, day);
  return year === 0 || date.getUTCMonth() !== month - 1 || date.getUTCDate() !== day ? null : date.getTime();
}

function parseDateTime(text: string): { readonly millis: number; readonly micros: number } | null {
  const parts = /^(\d{4})-(\d\d)-(\d\d)(?:[ T](\d\d):(\d\d):(\d\d)(?:\.(\d{1,6}))?)?$/.exec(text);
  if (parts === null) throw new ConnectDataError('Invalid MySQL date or time value ' + text);
  const day = calendarMillis(Number(parts[1]), Number(parts[2]), Number(parts[3]));
  if (day === null) return null;
  const seconds = Number(parts[4] ?? 0) * 3_600 + Number(parts[5] ?? 0) * 60 + Number(parts[6] ?? 0);
  return { millis: day + seconds * 1_000, micros: Number((parts[7] ?? '').padEnd(6, '0')) };
}

function dateToEpochDays(text: string, optional: boolean): number | null {
  const parsed = parseDateTime(text);
  if (parsed === null) return optional ? null : 0;
  return Math.floor(parsed.millis / 86_400_000);
}

function dateTimeToMicros(text: string, optional: boolean): bigint | null {
  const parsed = parseDateTime(text);
  if (parsed === null) return optional ? null : 0n;
  return BigInt(parsed.millis) * 1_000n + BigInt(parsed.micros);
}

function zonedTimestamp(text: string, precision: number, optional: boolean): string | null {
  const parsed = parseDateTime(text);
  if (parsed === null && optional) return null;
  const date = parsed === null ? '1970-01-01T00:00:00' : text.replace(' ', 'T').slice(0, 19);
  const fraction = /\.(\d+)/.exec(text)?.[1] ?? '';
  return date + (precision === 0 ? '' : `.${fraction.padEnd(precision, '0').slice(0, precision)}`) + 'Z';
}

function timeToMicros(text: string): bigint {
  const match = /^(-)?(\d{1,3}):([0-5]\d):([0-5]\d)(?:\.(\d{1,6}))?$/.exec(text);
  if (match === null) throw new ConnectDataError('Invalid MySQL TIME value ' + text);
  const seconds = Number(match[2]) * 3_600 + Number(match[3]) * 60 + Number(match[4]);
  const micros = BigInt(seconds) * 1_000_000n + BigInt((match[5] ?? '').padEnd(6, '0'));
  return match[1] === '-' ? -micros : micros;
}
