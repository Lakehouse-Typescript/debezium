import type { DecimalHandlingMode } from './config.js';
import { temporalPrecision } from './type-modifiers.js';
import type { PgVectorKind } from './vector.js';
import type { PreciseDecimal } from '../core/types.js';

export const INT64_MIN = -(1n << 63n);

export const INT64_MAX = (1n << 63n) - 1n;

export const POSTGRES_DATE_NEGATIVE_INFINITY = -2_147_472_691;

export const POSTGRES_DATE_POSITIVE_INFINITY = 2_146_033_979;

// Debezium reports infinite timestamps as the pgjdbc sentinels in milliseconds and as the int64 limits in microseconds.
const POSTGRES_TIMESTAMP_NEGATIVE_INFINITY_MS = -9_223_372_036_832_400_000n;

const POSTGRES_TIMESTAMP_POSITIVE_INFINITY_MS = 9_223_372_036_825_200_000n;

const DECODERBUFS_TIMESTAMP_MIN_US = -211_813_488_000_000_000n;

const DECODERBUFS_TIMESTAMP_MAX_US = 9_223_371_331_200_000_000n;

const DECODERBUFS_DATE_POSITIVE_INFINITY = -2_147_472_692;

const DECODERBUFS_DATE_NEGATIVE_INFINITY = -2_147_472_691;

export const MICROSECONDS_PER_DAY = 86_400_000_000n;

export interface PostgresTypeMappings {
  readonly arrayElementTypeOids: ReadonlyMap<number, number>;
  readonly typeNames?: ReadonlyMap<number, string>;
  readonly domainBaseTypeOids: ReadonlyMap<number, number>;
  readonly domainTypeModifiers: ReadonlyMap<number, number>;
  readonly typeDelimiters: ReadonlyMap<number, string>;
  readonly hstoreTypeOids: ReadonlySet<number>;
  readonly citextTypeOids: ReadonlySet<number>;
  readonly ltreeTypeOids: ReadonlySet<number>;
  readonly pgVectorTypeOids: ReadonlyMap<number, PgVectorKind>;
  readonly postgisTypeOids: ReadonlyMap<number, 'geometry' | 'geography'>;
  readonly rangeSubtypeTypeOids: ReadonlyMap<number, number>;
  readonly multirangeRangeTypeOids: ReadonlyMap<number, number>;
  readonly enumTypeOids?: ReadonlySet<number>;
  readonly enumLabels?: ReadonlyMap<number, readonly string[]>;
  readonly lcMonetary?: string;
  readonly moneyScale?: number;
}

export function parseDecoderbufsTemporalValue(
  typeOid: number,
  typeMod: number,
  source: number | bigint,
): unknown {
  const value = typeof source === 'bigint' ? source : BigInt(Math.trunc(source));
  switch (typeOid) {
    case 1082: {
      const days = Number(value);
      if (days === DECODERBUFS_DATE_POSITIVE_INFINITY) return POSTGRES_DATE_POSITIVE_INFINITY;
      if (days === DECODERBUFS_DATE_NEGATIVE_INFINITY) return POSTGRES_DATE_NEGATIVE_INFINITY;
      return days;
    }
    case 1083:
      return timeValue(value, temporalPrecision(typeMod));
    case 1114:
      if (value >= DECODERBUFS_TIMESTAMP_MAX_US) return timestampInfinityValue(true, temporalPrecision(typeMod));
      if (value < DECODERBUFS_TIMESTAMP_MIN_US) return timestampInfinityValue(false, temporalPrecision(typeMod));
      return timestampValue(value, temporalPrecision(typeMod));
    case 1184:
      if (value >= DECODERBUFS_TIMESTAMP_MAX_US) {
        return timestampInfinityValue(true, temporalPrecision(typeMod));
      }
      if (value < DECODERBUFS_TIMESTAMP_MIN_US) {
        return timestampInfinityValue(false, temporalPrecision(typeMod));
      }
      return timestampWithTimeZoneMicroseconds(value, temporalPrecision(typeMod));
    case 1266:
      return value === MICROSECONDS_PER_DAY
        ? '24:00:00Z'
        : formatTimeWithTimeZoneMicroseconds(value, temporalPrecision(typeMod));
    default:
      return undefined;
  }
}

export function parseDecoderbufsMoneyValue(
  source: bigint,
  mappings: PostgresTypeMappings,
  decimalHandlingMode: DecimalHandlingMode,
  moneyFractionDigits: number,
): unknown {
  const scale = mappings.moneyScale ?? 2;
  return moneyValue(scaledIntegerText(source, scale), { ...mappings, moneyScale: scale }, decimalHandlingMode, moneyFractionDigits);
}

export function decimalValue(value: string, mode: DecimalHandlingMode, targetScale?: number): unknown {
  if (mode === 'string' || value === 'NaN' || value === 'Infinity' || value === '-Infinity') return value;
  if (mode === 'double') {
    const parsed = Number(value);
    return Number.isFinite(parsed) ? parsed : value;
  }
  return preciseDecimal(value, targetScale) ?? value;
}

function preciseDecimal(value: string, targetScale?: number): PreciseDecimal | null {
  const match = /^([+-]?)(\d*)(?:\.(\d*))?(?:[eE]([+-]?\d+))?$/.exec(value);
  if (match === null) return null;
  const integer = match[2] ?? '';
  const fraction = match[3] ?? '';
  const exponent = Number(match[4] ?? 0);
  if (!Number.isSafeInteger(exponent)) return null;
  let scale = fraction.length - exponent;
  if (scale > 16_383 || scale < -131_072) return null;
  let digits = `${integer}${fraction}`.replace(/^0+/, '') || '0';
  if (scale < 0) {
    digits += '0'.repeat(-scale);
    scale = 0;
  }
  let magnitude = BigInt(digits);
  if (targetScale !== undefined) {
    if (!Number.isInteger(targetScale) || targetScale < -16_383 || targetScale > 16_383) return null;
    if (scale < targetScale) {
      magnitude *= 10n ** BigInt(targetScale - scale);
    } else if (scale > targetScale) {
      const divisor = 10n ** BigInt(scale - targetScale);
      magnitude = (magnitude + divisor / 2n) / divisor;
    }
    scale = targetScale;
  }
  const unscaled = match[1] === '-' && magnitude !== 0n ? -magnitude : magnitude;
  return { scale, value: integerToTwosComplement(unscaled) };
}

export function moneyValue(
  value: string,
  mappings: PostgresTypeMappings,
  mode: DecimalHandlingMode,
  moneyFractionDigits: number,
): unknown {
  if (mappings.moneyScale === undefined) return value;
  return decimalValue(value, mode, mode === 'precise' ? moneyFractionDigits : undefined);
}

export function scaledIntegerText(value: bigint, scale: number): string {
  const negative = value < 0n;
  let digits = (negative ? -value : value).toString();
  if (scale === 0) return `${negative && value !== 0n ? '-' : ''}${digits}`;
  digits = digits.padStart(scale + 1, '0');
  return `${negative && value !== 0n ? '-' : ''}${digits.slice(0, -scale)}.${digits.slice(-scale)}`;
}

function integerToTwosComplement(value: bigint): Buffer {
  let length = 1;
  while (value < -(1n << BigInt(length * 8 - 1)) || value > (1n << BigInt(length * 8 - 1)) - 1n) {
    length++;
  }
  const hex = BigInt.asUintN(length * 8, value).toString(16).padStart(length * 2, '0');
  return Buffer.from(hex, 'hex');
}

export function timestampWithTimeZoneMicroseconds(unixMicroseconds: bigint, precision: number): string {
  const date = floorDivide(unixMicroseconds, MICROSECONDS_PER_DAY);
  const time = unixMicroseconds - date * MICROSECONDS_PER_DAY;
  return formatTimestampString(date, time, precision);
}

function formatTimestampString(epochDays: bigint, timeMicroseconds: bigint, precision: number): string {
  const { year, month, day } = civilDateFromEpochDays(epochDays);
  const hours = timeMicroseconds / 3_600_000_000n;
  const minutes = timeMicroseconds / 60_000_000n % 60n;
  const seconds = timeMicroseconds / 1_000_000n % 60n;
  const fraction = (timeMicroseconds % 1_000_000n).toString().padStart(6, '0');
  const date = `${formatIsoYear(year)}-${month.toString().padStart(2, '0')}-${day.toString().padStart(2, '0')}`;
  const clock = [hours, minutes, seconds].map((part) => part.toString().padStart(2, '0')).join(':');
  return `${date}T${clock}${precision === 0 ? '' : `.${fraction.slice(0, precision)}`}Z`;
}

export function formatTimeWithTimeZoneMicroseconds(microseconds: bigint, precision: number): string {
  const day = 86_400_000_000n;
  const normalized = ((microseconds % day) + day) % day;
  const wholeSeconds = normalized / 1_000_000n;
  const fraction = (normalized % 1_000_000n).toString().padStart(6, '0').slice(0, precision).replace(/0+$/u, '');
  const hours = wholeSeconds / 3600n;
  const minutes = wholeSeconds / 60n % 60n;
  const seconds = wholeSeconds % 60n;
  const clock = [hours, minutes, seconds].map((part) => part.toString().padStart(2, '0')).join(':');
  return `${clock}${fraction === '' ? '' : `.${fraction}`}Z`;
}

export interface ParsedCalendarDate {
  readonly year: bigint;
  readonly month: number;
  readonly day: number;
}

export function civilDateFromEpochDays(epochDays: bigint): ParsedCalendarDate {
  const shiftedDays = epochDays + 719_468n;
  const era = floorDivide(shiftedDays, 146_097n);
  const dayOfEra = shiftedDays - era * 146_097n;
  const yearOfEra = (dayOfEra - dayOfEra / 1_460n + dayOfEra / 36_524n - dayOfEra / 146_096n) / 365n;
  let year = yearOfEra + era * 400n;
  const dayOfYear = dayOfEra - (365n * yearOfEra + yearOfEra / 4n - yearOfEra / 100n);
  const monthPrime = (5n * dayOfYear + 2n) / 153n;
  const day = dayOfYear - (153n * monthPrime + 2n) / 5n + 1n;
  const month = monthPrime + (monthPrime < 10n ? 3n : -9n);
  year += month <= 2n ? 1n : 0n;
  return { year, month: Number(month), day: Number(day) };
}

function formatIsoYear(year: bigint): string {
  if (year >= 0n && year <= 9_999n) return year.toString().padStart(4, '0');
  if (year < 0n) return `-${(-year).toString().padStart(4, '0')}`;
  return `+${year}`;
}

export function timestampInfinityValue(positive: boolean, precision: number): bigint {
  if (precision > 3) return positive ? INT64_MAX : INT64_MIN;
  return positive ? POSTGRES_TIMESTAMP_POSITIVE_INFINITY_MS : POSTGRES_TIMESTAMP_NEGATIVE_INFINITY_MS;
}

export function timeValue(microseconds: bigint, precision: number): bigint | number {
  return precision > 3 ? microseconds : Number(microseconds / 1000n);
}

export function timestampValue(unixMicroseconds: bigint, precision: number): bigint | number {
  if (precision > 3) return unixMicroseconds;
  return preciseInteger(floorDivide(unixMicroseconds, 1000n));
}

function preciseInteger(value: bigint): bigint | number {
  return value < BigInt(Number.MIN_SAFE_INTEGER) || value > BigInt(Number.MAX_SAFE_INTEGER)
    ? value
    : Number(value);
}

export function floorDivide(value: bigint, divisor: bigint): bigint {
  if (value >= 0n) return value / divisor;
  return -((-value + divisor - 1n) / divisor);
}
