import { Schema, type SchemaOptions } from '../connect/data.js';
import { ConfigurationError } from '../core/errors.js';

export const TEMPORAL_PRECISION_MODES = [
  'adaptive', 'adaptive_time_microseconds', 'connect', 'isostring', 'microseconds', 'nanoseconds',
] as const;

/** How dates, times, and timestamps without a time zone are represented, as in Debezium's `time.precision.mode`. */
export type TemporalPrecisionMode = (typeof TEMPORAL_PRECISION_MODES)[number];

export interface TemporalConversion {
  readonly schema: Schema;
  /**
   * Converts a value. A timestamp that nanoseconds cannot hold becomes null, or the nearest value when `required`,
   * because a required field cannot be null.
   */
  readonly convert: (value: unknown, required?: boolean) => unknown;
}

type TemporalKind = 'date' | 'time' | 'timestamp';

const DAY_NANOS = 86_400_000_000_000n;
const INT64_MAX = 9_223_372_036_854_775_807n;
const INT64_MIN = -9_223_372_036_854_775_808n;
const sources: ReadonlyMap<string, { readonly kind: TemporalKind; readonly nanos: bigint }> = new Map([
  ['io.debezium.time.Date', { kind: 'date', nanos: 1n }],
  ['io.debezium.time.Time', { kind: 'time', nanos: 1_000_000n }],
  ['io.debezium.time.MicroTime', { kind: 'time', nanos: 1_000n }],
  ['io.debezium.time.NanoTime', { kind: 'time', nanos: 1n }],
  ['io.debezium.time.Timestamp', { kind: 'timestamp', nanos: 1_000_000n }],
  ['io.debezium.time.MicroTimestamp', { kind: 'timestamp', nanos: 1_000n }],
  ['io.debezium.time.NanoTimestamp', { kind: 'timestamp', nanos: 1n }],
]);

export function assertTemporalPrecisionMode(value: unknown, name: string): asserts value is TemporalPrecisionMode {
  if (!TEMPORAL_PRECISION_MODES.includes(value as TemporalPrecisionMode)) {
    throw new ConfigurationError(`${name} must be one of ${TEMPORAL_PRECISION_MODES.join(', ')}`);
  }
}

/** Returns the schema and conversion for a column whose adaptive schema is given, or null when nothing changes. */
export function temporalConversion(schema: Schema, mode: TemporalPrecisionMode): TemporalConversion | null {
  if (mode === 'adaptive') return null;
  if (schema.type === 'array' && schema.valueSchema !== undefined) {
    const element = temporalConversion(schema.valueSchema, mode);
    if (element === null) return null;
    const convertArray = (value: unknown): unknown => Array.isArray(value) ? value.map(convertArray) : element.convert(value);
    return { schema: Schema.array(element.schema, { optional: schema.optional }), convert: convertArray };
  }
  const source = schema.name === undefined || schema.name === null ? undefined : sources.get(schema.name);
  if (source === undefined) return null;
  const target = targetFor(source.kind, mode);
  if (target === null || target.name === schema.name) return null;
  const convert = (value: unknown, required = false): unknown => {
    if (value === null || value === undefined) return null;
    const units = BigInt(value as number | bigint);
    const infinite = source.kind === 'timestamp' ? INFINITE_TIMESTAMPS.get(units) : undefined;
    if (infinite !== undefined && (mode === 'connect' || mode === 'isostring')) return infinite[mode];
    const nanos = units * source.nanos;
    if (mode === 'nanoseconds' && infinite === undefined && !required && int64(nanos) !== nanos) return null;
    return target.fromNanos(nanos);
  };
  const options: SchemaOptions = {
    name: target.name,
    version: 1,
    optional: schema.optional,
    ...(schema.defaultValue === undefined || schema.defaultValue === null
      ? {}
      : { defaultValue: convert(schema.defaultValue, true) }),
  };
  return { schema: Schema.primitive(target.type, options), convert };
}

interface TemporalTarget {
  readonly type: 'int32' | 'int64' | 'string';
  readonly name: string;
  /** Converts nanoseconds, or days for a date. */
  readonly fromNanos: (value: bigint) => unknown;
}

/** What Debezium sends for PostgreSQL's infinite timestamps, by the adaptive value it starts from. */
const INFINITE_TIMESTAMPS: ReadonlyMap<bigint, { readonly connect: bigint; readonly isostring: string }> = new Map([
  [INT64_MAX, { connect: 9_223_372_036_825_200_000n, isostring: '+292278994-08-16T23:00:00Z' }],
  [9_223_372_036_825_200_000n, { connect: 9_223_372_036_825_200_000n, isostring: '+292278994-08-16T23:00:00Z' }],
  [INT64_MIN, { connect: -9_223_372_036_832_400_000n, isostring: '-292275055-05-16T23:00:00Z' }],
  [-9_223_372_036_832_400_000n, { connect: -9_223_372_036_832_400_000n, isostring: '-292275055-05-16T23:00:00Z' }],
]);

function targetFor(kind: TemporalKind, mode: TemporalPrecisionMode): TemporalTarget | null {
  switch (mode) {
    case 'connect':
      switch (kind) {
        case 'date': return { type: 'int32', name: 'org.apache.kafka.connect.data.Date', fromNanos: Number };
        case 'time':
          return { type: 'int32', name: 'org.apache.kafka.connect.data.Time', fromNanos: (nanos) => Number(floorDivide(nanos, 1_000_000n)) };
        case 'timestamp':
          return { type: 'int64', name: 'org.apache.kafka.connect.data.Timestamp', fromNanos: (nanos) => int64(floorDivide(nanos, 1_000_000n)) };
      }
      break;
    case 'isostring':
      switch (kind) {
        case 'date': return { type: 'string', name: 'io.debezium.time.IsoDate', fromNanos: (days) => `${isoDate(days)}Z` };
        case 'time': return { type: 'string', name: 'io.debezium.time.IsoTime', fromNanos: (nanos) => `${isoTime(nanos)}Z` };
        case 'timestamp': return { type: 'string', name: 'io.debezium.time.IsoTimestamp', fromNanos: isoTimestamp };
      }
      break;
    case 'nanoseconds':
      if (kind === 'time') return { type: 'int64', name: 'io.debezium.time.NanoTime', fromNanos: int64 };
      if (kind === 'timestamp') return { type: 'int64', name: 'io.debezium.time.NanoTimestamp', fromNanos: int64 };
      break;
    case 'microseconds':
    case 'adaptive_time_microseconds':
      if (kind === 'time') {
        return { type: 'int64', name: 'io.debezium.time.MicroTime', fromNanos: (nanos) => int64(floorDivide(nanos, 1_000n)) };
      }
      if (kind === 'timestamp' && mode === 'microseconds') {
        return { type: 'int64', name: 'io.debezium.time.MicroTimestamp', fromNanos: (nanos) => int64(floorDivide(nanos, 1_000n)) };
      }
      break;
    case 'adaptive':
      break;
  }
  return null;
}

function floorDivide(value: bigint, divisor: bigint): bigint {
  const quotient = value / divisor;
  return value % divisor < 0n ? quotient - 1n : quotient;
}

function int64(value: bigint): bigint {
  return value > INT64_MAX ? INT64_MAX : value < INT64_MIN ? INT64_MIN : value;
}

/** Formats a proleptic Gregorian date the way Java's LocalDate does, including years a JavaScript Date cannot hold. */
function isoDate(epochDays: bigint): string {
  const days = Number(epochDays) + 719_468;
  const era = Math.floor(days / 146_097);
  const dayOfEra = days - era * 146_097;
  const yearOfEra = Math.floor(
    (dayOfEra - Math.floor(dayOfEra / 1_460) + Math.floor(dayOfEra / 36_524) - Math.floor(dayOfEra / 146_096)) / 365,
  );
  const dayOfYear = dayOfEra - (365 * yearOfEra + Math.floor(yearOfEra / 4) - Math.floor(yearOfEra / 100));
  const shiftedMonth = Math.floor((5 * dayOfYear + 2) / 153);
  const day = dayOfYear - Math.floor((153 * shiftedMonth + 2) / 5) + 1;
  const month = shiftedMonth < 10 ? shiftedMonth + 3 : shiftedMonth - 9;
  const year = yearOfEra + era * 400 + (month <= 2 ? 1 : 0);
  const sign = year < 0 ? '-' : year > 9_999 ? '+' : '';
  return `${sign}${pad(Math.abs(year), 4)}-${pad(month, 2)}-${pad(day, 2)}`;
}

function pad(value: bigint | number, length: number): string {
  return String(value).padStart(length, '0');
}

function isoTime(nanos: bigint): string {
  // PostgreSQL accepts 24:00:00, which Java's LocalTime can only show as midnight.
  const time = nanos % DAY_NANOS;
  const seconds = time / 1_000_000_000n;
  return `${pad(seconds / 3600n, 2)}:${pad(seconds / 60n % 60n, 2)}:${pad(seconds % 60n, 2)}${fraction(time % 1_000_000_000n)}`;
}

function isoTimestamp(nanos: bigint): string {
  const days = floorDivide(nanos, DAY_NANOS);
  return `${isoDate(days)}T${isoTime(nanos - days * DAY_NANOS)}Z`;
}

function fraction(nanos: bigint): string {
  return nanos === 0n ? '' : `.${String(nanos).padStart(9, '0').replace(/0+$/, '')}`;
}
