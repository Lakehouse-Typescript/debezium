import { JsonConverter } from '../connect/converter.js';
import { ConnectDataError, Struct, type Schema } from '../connect/data.js';
import { convertGeometryFormat } from '../connect/geometry.js';
import type { JdbcChangeField, JdbcTargetColumn } from './dialect.js';

export type JdbcFlavor = 'postgres' | 'mysql' | 'sqlserver' | 'oracle';

const NANOS_PER_SECOND = 1_000_000_000n;
const NANOS_PER_DAY = 86_400n * NANOS_PER_SECOND;
const MAX_POSTGRES_BIT_LENGTH = 83_886_080;

const NUMERIC_COLUMN_TYPES = new Set([
  'int2', 'int4', 'int8', 'numeric', 'float4', 'float8',
  'tinyint', 'smallint', 'mediumint', 'int', 'bigint', 'decimal', 'float', 'double',
]);
const INTEGER_COLUMN_TYPES = new Set([
  'int2', 'int4', 'int8', 'tinyint', 'smallint', 'mediumint', 'int', 'bigint',
]);
const TEXT_COLUMN_TYPES = new Set([
  'text', 'varchar', 'bpchar', 'citext', 'char', 'tinytext', 'mediumtext', 'longtext',
]);
const BINARY_COLUMN_TYPES = new Set([
  'bytea', 'binary', 'varbinary', 'tinyblob', 'blob', 'mediumblob', 'longblob',
]);
const MYSQL_GEOMETRY_COLUMN_TYPES = new Set([
  'geometry', 'point', 'linestring', 'polygon', 'multipoint', 'multilinestring', 'multipolygon', 'geomcollection',
  'geometrycollection',
]);

const DATE_INFINITY = new Map([[2_146_033_979n, 'infinity'], [-2_147_472_691n, '-infinity']]);
const TIMESTAMP_MICROS_INFINITY = new Map([
  [9_223_372_036_825_200_000n, 'infinity'],
  [-9_223_372_036_832_400_000n, '-infinity'],
]);
const TIMESTAMP_MILLIS_INFINITY = new Map([
  [9_223_372_036_825_200n, 'infinity'],
  [-9_223_372_036_832_400n, '-infinity'],
]);

const jsonConverter = new JsonConverter({ schemasEnable: false, decimalFormat: 'NUMERIC' });

/** Converts a Connect value to the representation that the target database stores without losing information. */
export function bindJdbcValue(
  flavor: JdbcFlavor,
  field: JdbcChangeField,
  column: JdbcTargetColumn | undefined,
  timeZone: string,
): unknown {
  return bindValue(flavor, field.value, field.schema, column, timeZone, field.name);
}

function bindValue(
  flavor: JdbcFlavor,
  value: unknown,
  schema: Schema | null,
  column: JdbcTargetColumn | undefined,
  timeZone: string,
  name: string,
): unknown {
  if (value === null || value === undefined) return null;
  const type = column?.type;
  if (typeof value === 'bigint' || typeof value === 'number') {
    const temporal = bindTemporalNumber(flavor, value, schema, type);
    if (temporal !== undefined) return temporal;
  }
  if (typeof value === 'number') {
    if (!Number.isFinite(value) && flavor === 'mysql') {
      throw new ConnectDataError(`MySQL cannot store ${value} in column ${name}`);
    }
    return Object.is(value, -0) && flavor === 'postgres' ? '-0' : value;
  }
  if (typeof value === 'boolean') {
    if (flavor === 'oracle' || (type !== undefined && (NUMERIC_COLUMN_TYPES.has(type) || type === 'bit' || type === 'varbit'))) {
      return value ? 1 : 0;
    }
    return value;
  }
  if (typeof value === 'string') return bindString(flavor, value, schema, type, timeZone);
  if (value instanceof Uint8Array) {
    if (schema?.name === 'org.apache.kafka.connect.data.Decimal') {
      return bindDecimal(decimalText(value, Number(schema.parameters.scale ?? 0)), type);
    }
    if (schema?.name === 'io.debezium.data.Bits') return bindBits(flavor, value, schema, type);
    return Buffer.from(value.buffer, value.byteOffset, value.byteLength);
  }
  if (value instanceof Struct) return bindStruct(flavor, value, type);
  if (Array.isArray(value)) return bindArray(flavor, value, schema, column, timeZone, name);
  if (value instanceof Date) return value;
  if (type === 'hstore') return hstoreText(value);
  return jsonText(value, schema);
}

function bindTemporalNumber(
  flavor: JdbcFlavor,
  value: bigint | number,
  schema: Schema | null,
  type: string | undefined,
): unknown {
  // The Oracle client needs typed bind variables for dates, so those values are passed through.
  if (schema?.name === undefined || flavor === 'oracle' || (type !== undefined && NUMERIC_COLUMN_TYPES.has(type))) return undefined;
  const integer = (): bigint => BigInt(value);
  switch (schema.name) {
    case 'io.debezium.time.Date':
    case 'org.apache.kafka.connect.data.Date':
      // SQL Server reads a dashed date in a datetime column according to the session language.
      if (flavor === 'sqlserver') return dateText(flavor, integer())[0].replaceAll('-', '');
      return (flavor === 'postgres' ? DATE_INFINITY.get(integer()) : undefined) ??
        withEra(...dateText(flavor, integer()));
    case 'io.debezium.time.Time':
    case 'org.apache.kafka.connect.data.Time':
      return bindTime(flavor, integer() * 1_000_000n, type);
    case 'io.debezium.time.MicroTime':
      return bindTime(flavor, integer() * 1_000n, type);
    case 'io.debezium.time.NanoTime':
      return bindTime(flavor, integer(), type);
    case 'io.debezium.time.Timestamp':
    case 'org.apache.kafka.connect.data.Timestamp':
      return (flavor === 'postgres' ? TIMESTAMP_MILLIS_INFINITY.get(integer()) : undefined) ??
        timestampText(flavor, integer() * 1_000_000n, type);
    case 'io.debezium.time.MicroTimestamp':
      return (flavor === 'postgres' ? TIMESTAMP_MICROS_INFINITY.get(integer()) : undefined) ??
        timestampText(flavor, integer() * 1_000n, type);
    case 'io.debezium.time.NanoTimestamp':
      return timestampText(flavor, integer(), type);
    case 'io.debezium.time.MicroDuration':
      return type === 'interval' ? `${integer()} microseconds` : undefined;
    case 'io.debezium.time.NanoDuration':
      return type === 'interval' ? `${fixedPoint(integer(), 9)} seconds` : undefined;
    default:
      return undefined;
  }
}

function bindString(
  flavor: JdbcFlavor,
  value: string,
  schema: Schema | null,
  type: string | undefined,
  timeZone: string,
): string {
  if (type !== undefined && TEXT_COLUMN_TYPES.has(type)) return value;
  if (schema?.name === 'io.debezium.time.ZonedTimestamp') {
    const instant = parseZonedTimestamp(value);
    if (instant === null || flavor === 'sqlserver' || flavor === 'oracle') return value;
    const keepsInstant = type === 'timestamptz' || (type === undefined ? flavor === 'postgres' : type === 'timestamp' && flavor === 'mysql');
    return timestampText(flavor, keepsInstant ? instant : instant + zoneOffsetNanos(timeZone, instant), type);
  }
  if (schema?.name === 'io.debezium.time.ZonedTime' && (type === 'time' || (type === undefined && flavor === 'mysql'))) {
    return zonedTimeText(value, timeZone);
  }
  return value;
}

function bindTime(flavor: JdbcFlavor, nanos: bigint, type: string | undefined): string {
  if (type === 'timestamp' || type === 'timestamptz' || type === 'datetime') return timestampText(flavor, nanos, type);
  return timeText(flavor, nanos);
}

function bindDecimal(text: string, type: string | undefined): string {
  return type !== undefined && INTEGER_COLUMN_TYPES.has(type) ? text.replace(/\.0+$/, '') : text;
}

/** Debezium encodes bit strings least significant byte first. */
function bindBits(flavor: JdbcFlavor, value: Uint8Array, schema: Schema, type: string | undefined): unknown {
  if (type !== undefined && BINARY_COLUMN_TYPES.has(type)) return Buffer.from(value);
  const bigEndian = Buffer.from(value).reverse();
  if (flavor !== 'postgres') return bigEndian.length === 0 ? Buffer.alloc(1) : bigEndian;
  const number = bigEndian.length === 0 ? 0n : BigInt(`0x${bigEndian.toString('hex')}`);
  if (type !== undefined && NUMERIC_COLUMN_TYPES.has(type)) return number.toString();
  const digits = number.toString(2);
  const length = Number(schema.parameters.length ?? 0);
  // Variable-length bit columns do not record how many leading zeros the value had.
  return type === 'varbit' || length > MAX_POSTGRES_BIT_LENGTH ? digits : digits.padStart(length, '0');
}

function bindStruct(flavor: JdbcFlavor, value: Struct, type: string | undefined): unknown {
  const field = (name: string): unknown => value.schema.field(name) === undefined ? null : value.get(name);
  switch (value.schema.name) {
    case 'io.debezium.data.VariableScaleDecimal':
      return bindDecimal(decimalText(field('value') as Uint8Array, field('scale') as number), type);
    case 'io.debezium.data.geometry.Point':
      if (flavor === 'postgres' && (type === 'point' || type === undefined)) return `(${String(field('x'))},${String(field('y'))})`;
      return bindGeometry(flavor, field('wkb'), field('srid'), type) ?? jsonText(value, value.schema);
    case 'io.debezium.data.geometry.Geometry':
    case 'io.debezium.data.geometry.Geography':
      return bindGeometry(flavor, field('wkb'), field('srid'), type) ?? jsonText(value, value.schema);
    case 'io.debezium.data.geometry.Circle':
      if (type === 'circle') {
        const center = field('center');
        if (center instanceof Struct) return `<(${String(center.get('x'))},${String(center.get('y'))}),${String(field('radius'))}>`;
      }
      break;
    case 'io.debezium.data.geometry.Line':
      if (type === 'line') return `{${String(field('a'))},${String(field('b'))},${String(field('c'))}}`;
      break;
  }
  return jsonText(value, value.schema);
}

function bindGeometry(flavor: JdbcFlavor, wkb: unknown, srid: unknown, type: string | undefined): unknown {
  if (!(wkb instanceof Uint8Array)) return undefined;
  const spatialReference = typeof srid === 'number' ? srid : null;
  if (flavor === 'postgres' && (type === undefined || type === 'geometry' || type === 'geography')) {
    return convertGeometryFormat(wkb, spatialReference, 'ewkb').toString('hex');
  }
  if (flavor === 'mysql' && (type === undefined || MYSQL_GEOMETRY_COLUMN_TYPES.has(type))) {
    const prefix = Buffer.alloc(4);
    prefix.writeUInt32LE(spatialReference ?? 0);
    return Buffer.concat([prefix, convertGeometryFormat(wkb, null, 'wkb')]);
  }
  return undefined;
}

function bindArray(
  flavor: JdbcFlavor,
  value: readonly unknown[],
  schema: Schema | null,
  column: JdbcTargetColumn | undefined,
  timeZone: string,
  name: string,
): unknown {
  const type = column?.type;
  if (type === 'vector' || type === 'halfvec') {
    if (flavor === 'postgres') return `[${value.join(',')}]`;
    const bytes = Buffer.alloc(value.length * 4);
    value.forEach((component, index) => bytes.writeFloatLE(Number(component), index * 4));
    return bytes;
  }
  if (flavor !== 'postgres' || (type !== undefined && column?.elementType === undefined)) return jsonText(value, schema);
  const elementColumn = column?.elementType === undefined
    ? undefined
    : { name, type: column.elementType, elementType: column.elementType };
  return value.map((element) => bindValue(flavor, element, schema?.valueSchema ?? null,
    Array.isArray(element) || elementColumn === undefined ? elementColumn : { name, type: elementColumn.type }, timeZone, name));
}

function jsonText(value: unknown, schema: Schema | null): string {
  return Buffer.from(jsonConverter.fromConnectData('', schema, value)!).toString('utf8');
}

function hstoreText(value: unknown): string {
  const entries = value instanceof Map ? [...value.entries()] : Object.entries(value as Record<string, unknown>);
  const quote = (text: string): string => `"${text.replaceAll('\\', '\\\\').replaceAll('"', '\\"')}"`;
  return entries.map(([key, member]) =>
    `${quote(String(key))}=>${member === null || member === undefined ? 'NULL' : quote(String(member))}`).join(',');
}

export function unscaledDecimal(value: Uint8Array): bigint {
  return value.length === 0 ? 0n : BigInt.asIntN(value.length * 8, BigInt(`0x${Buffer.from(value).toString('hex')}`));
}

export function decimalText(value: Uint8Array, scale: number): string {
  const unscaled = unscaledDecimal(value);
  return scale < 0 ? (unscaled * 10n ** BigInt(-scale)).toString() : fixedPoint(unscaled, scale);
}

function fixedPoint(unscaled: bigint, scale: number): string {
  if (scale === 0) return unscaled.toString();
  const digits = (unscaled < 0n ? -unscaled : unscaled).toString().padStart(scale + 1, '0');
  return `${unscaled < 0n ? '-' : ''}${digits.slice(0, -scale)}.${digits.slice(-scale)}`;
}

export function floorDivide(value: bigint, divisor: bigint): bigint {
  const quotient = value / divisor;
  return value % divisor < 0n ? quotient - 1n : quotient;
}

export function civilDate(epochDays: bigint): readonly [bigint, bigint, bigint] {
  const shifted = epochDays + 719_468n;
  const era = floorDivide(shifted, 146_097n);
  const dayOfEra = shifted - era * 146_097n;
  const yearOfEra = (dayOfEra - dayOfEra / 1_460n + dayOfEra / 36_524n - dayOfEra / 146_096n) / 365n;
  const dayOfYear = dayOfEra - (365n * yearOfEra + yearOfEra / 4n - yearOfEra / 100n);
  const monthPrime = (5n * dayOfYear + 2n) / 153n;
  const day = dayOfYear - (153n * monthPrime + 2n) / 5n + 1n;
  const month = monthPrime < 10n ? monthPrime + 3n : monthPrime - 9n;
  return [yearOfEra + era * 400n + (month <= 2n ? 1n : 0n), month, day];
}

/** Formats a date like java.time.LocalDate, such as 2024-02-29 and +10000-01-01. */
export function isoDate(epochDays: bigint): string {
  const [year, month, day] = civilDate(epochDays);
  const yearText = `${year < 0n ? '-' : year > 9_999n ? '+' : ''}${(year < 0n ? -year : year).toString().padStart(4, '0')}`;
  return `${yearText}-${month.toString().padStart(2, '0')}-${day.toString().padStart(2, '0')}`;
}

export function isoTime(nanos: bigint): string {
  return timeText('postgres', nanos);
}

export function isoTimestamp(epochNanos: bigint): string {
  const days = floorDivide(epochNanos, NANOS_PER_DAY);
  return `${isoDate(days)}T${isoTime(epochNanos - days * NANOS_PER_DAY)}Z`;
}

function dateText(flavor: JdbcFlavor, epochDays: bigint): readonly [string, boolean] {
  const [year, month, day] = civilDate(epochDays);
  const beforeChrist = year <= 0n && flavor === 'postgres';
  const shown = beforeChrist ? 1n - year : year;
  const sign = shown < 0n ? '-' : '';
  const yearText = (shown < 0n ? -shown : shown).toString().padStart(4, '0');
  return [`${sign}${yearText}-${month.toString().padStart(2, '0')}-${day.toString().padStart(2, '0')}`, beforeChrist];
}

function withEra(text: string, beforeChrist: boolean): string {
  return beforeChrist ? `${text} BC` : text;
}

function timeText(flavor: JdbcFlavor, nanos: bigint): string {
  const negative = nanos < 0n;
  const absolute = negative ? -nanos : nanos;
  const seconds = absolute / NANOS_PER_SECOND;
  const pad = (part: bigint): string => part.toString().padStart(2, '0');
  // SQL Server rejects literals with more than seven fractional digits.
  const fraction = (absolute % NANOS_PER_SECOND).toString().padStart(9, '0')
    .slice(0, flavor === 'sqlserver' ? 7 : 9).replace(/0+$/, '');
  return `${negative ? '-' : ''}${pad(seconds / 3_600n)}:${pad(seconds / 60n % 60n)}:${pad(seconds % 60n)}` +
    (fraction.length === 0 ? '' : `.${fraction}`);
}

function timestampText(flavor: JdbcFlavor, epochNanos: bigint, type: string | undefined): string {
  const days = floorDivide(epochNanos, NANOS_PER_DAY);
  const [date, beforeChrist] = dateText(flavor, days);
  const text = `${date}${flavor === 'sqlserver' ? 'T' : ' '}${timeText(flavor, epochNanos - days * NANOS_PER_DAY)}`;
  // PostgreSQL ignores the offset for timestamp columns and needs it for timestamptz columns.
  const offset = flavor === 'postgres' && !(type !== undefined && TEXT_COLUMN_TYPES.has(type)) ? '+00' : '';
  return withEra(text + offset, beforeChrist);
}

export function parseZonedTimestamp(value: string): bigint | null {
  const match = /^([+-]?\d{4,})-(\d{2})-(\d{2})T(\d{2}):(\d{2})(?::(\d{2})(?:\.(\d{1,9}))?)?(Z|[+-]\d{2}(?::?\d{2}(?::?\d{2})?)?)$/
    .exec(value);
  if (match === null) return null;
  const year = BigInt(match[1]!);
  const month = BigInt(match[2]!);
  const shiftedYear = month <= 2n ? year - 1n : year;
  const era = floorDivide(shiftedYear, 400n);
  const yearOfEra = shiftedYear - era * 400n;
  const dayOfYear = (153n * (month + (month > 2n ? -3n : 9n)) + 2n) / 5n + BigInt(match[3]!) - 1n;
  const days = era * 146_097n + yearOfEra * 365n + yearOfEra / 4n - yearOfEra / 100n + dayOfYear - 719_468n;
  const seconds = BigInt(match[4]!) * 3_600n + BigInt(match[5]!) * 60n + BigInt(match[6] ?? 0) - offsetSeconds(match[8]!);
  return days * NANOS_PER_DAY + seconds * NANOS_PER_SECOND + BigInt((match[7] ?? '').padEnd(9, '0'));
}

function zonedTimeText(value: string, timeZone: string): string {
  const match = /^(\d{2}):(\d{2})(?::(\d{2})(?:\.(\d{1,9}))?)?(Z|[+-]\d{2}(?::?\d{2}(?::?\d{2})?)?)$/.exec(value);
  if (match === null) return value;
  const local = (BigInt(match[1]!) * 3_600n + BigInt(match[2]!) * 60n + BigInt(match[3] ?? 0)) * NANOS_PER_SECOND +
    BigInt((match[4] ?? '').padEnd(9, '0'));
  const shift = zoneOffsetNanos(timeZone, BigInt(Date.now()) * 1_000_000n) - offsetSeconds(match[5]!) * NANOS_PER_SECOND;
  if (shift === 0n) return timeText('postgres', local);
  const shifted = local + shift;
  return timeText('postgres', shifted - floorDivide(shifted, NANOS_PER_DAY) * NANOS_PER_DAY);
}

function offsetSeconds(offset: string): bigint {
  if (offset === 'Z') return 0n;
  const digits = offset.slice(1).replaceAll(':', '').padEnd(6, '0');
  const seconds = BigInt(digits.slice(0, 2)) * 3_600n + BigInt(digits.slice(2, 4)) * 60n + BigInt(digits.slice(4, 6));
  return offset.startsWith('-') ? -seconds : seconds;
}

export function isTimeZone(timeZone: string): boolean {
  try {
    new Intl.DateTimeFormat('en-US', { timeZone });
    return true;
  } catch {
    return false;
  }
}

export function zoneOffsetNanos(timeZone: string, epochNanos: bigint): bigint {
  if (timeZone === 'UTC') return 0n;
  const milliseconds = Number(floorDivide(epochNanos, 1_000_000n));
  if (Math.abs(milliseconds) > 8_640_000_000_000_000) {
    throw new ConnectDataError(`Timestamp is outside the range supported for time zone ${timeZone}`);
  }
  const parts = Object.fromEntries(zoneFormatter(timeZone).formatToParts(new Date(milliseconds))
    .map((part) => [part.type, part.value]));
  const year = parts['era'] === 'BC' ? 1 - Number(parts['year']) : Number(parts['year']);
  const local = new Date(0);
  local.setUTCFullYear(year, Number(parts['month']) - 1, Number(parts['day']));
  local.setUTCHours(Number(parts['hour']), Number(parts['minute']), Number(parts['second']));
  const wholeSeconds = Math.floor(milliseconds / 1_000) * 1_000;
  return BigInt(local.getTime() - wholeSeconds) * 1_000_000n;
}

const zoneFormatters = new Map<string, Intl.DateTimeFormat>();

function zoneFormatter(timeZone: string): Intl.DateTimeFormat {
  let formatter = zoneFormatters.get(timeZone);
  if (formatter === undefined) {
    formatter = new Intl.DateTimeFormat('en-US', {
      timeZone, calendar: 'gregory', numberingSystem: 'latn', hourCycle: 'h23', era: 'short',
      year: 'numeric', month: 'numeric', day: 'numeric', hour: 'numeric', minute: 'numeric', second: 'numeric',
    });
    zoneFormatters.set(timeZone, formatter);
  }
  return formatter;
}
