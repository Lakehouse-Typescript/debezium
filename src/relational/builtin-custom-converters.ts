import iconvLite from 'iconv-lite';
import { compileWholeValueRegex } from '../core/regex.js';
import { ConnectDataError, SchemaBuilder } from '../connect/data.js';
import type { CustomConverter, CustomConverterFactory } from './column-metadata.js';

export const BINLOG_TINYINT_ONE_TO_BOOLEAN_CONVERTER =
  'io.debezium.connector.binlog.converters.TinyIntOneToBooleanConverter';

export const BINLOG_ZERO_DATE_FALLBACK_CONVERTER =
  'io.debezium.connector.binlog.converters.ZeroDateFallbackConverter';

const MYSQL_TINYINT_ONE_TO_BOOLEAN_CONVERTER =
  'io.debezium.connector.mysql.converters.TinyIntOneToBooleanConverter';

const ORACLE_NUMBER_ONE_TO_BOOLEAN_CONVERTER =
  'io.debezium.connector.oracle.converters.NumberOneToBooleanConverter';

const ORACLE_RAW_TO_STRING_CONVERTER =
  'io.debezium.connector.oracle.converters.RawToStringConverter';

type TextEncoding = import('iconv-lite').Encoding;

/** Converts selected MySQL and MariaDB TINYINT(1) columns to Connect BOOLEAN values. */
export class TinyIntOneToBooleanConverter implements CustomConverter {
  private selectors: readonly RegExp[] = [];
  private lengthChecker = true;

  configure(properties: Readonly<Record<string, string>>): void {
    this.selectors = compileColumnSelectors(properties['selector'], 'TinyIntOneToBooleanConverter');
    const lengthChecker = properties['length.checker'];
    if (lengthChecker !== undefined) {
      const normalized = lengthChecker.trim().toLowerCase();
      if (normalized !== 'true' && normalized !== 'false') {
        throw new ConnectDataError('TinyIntOneToBooleanConverter length.checker must be true or false');
      }
      this.lengthChecker = normalized === 'true';
    }
  }

  converterFor(
    field: Parameters<CustomConverter['converterFor']>[0],
    registration: Parameters<CustomConverter['converterFor']>[1],
  ): void {
    const typeName = field.typeName().toUpperCase();
    if ((typeName !== 'TINYINT' && typeName !== 'TINYINT UNSIGNED') ||
      (this.lengthChecker && field.length() !== 1) || !matchesColumn(this.selectors, field.dataCollection() + '.' + field.name())) {
      return;
    }

    const convert = (input: unknown): boolean | null => {
      if (input === null || input === undefined) {
        if (field.isOptional()) return null;
        if (field.hasDefaultValue() && field.defaultValue() !== null && field.defaultValue() !== undefined) {
          return convert(field.defaultValue());
        }
        return false;
      }
      if (typeof input === 'boolean') return input;
      if (typeof input === 'number') return (Math.trunc(input) | 0) !== 0;
      if (typeof input === 'bigint') return BigInt.asIntN(32, input) !== 0n;
      if (typeof input === 'string') {
        if (/^[+-]?\d+$/.test(input)) {
          const parsed = Number(input);
          if (Number.isInteger(parsed) && parsed >= -2_147_483_648 && parsed <= 2_147_483_647) return parsed !== 0;
        }
        return input.toLowerCase() === 'true';
      }
      return false;
    };

    registration.register(schemaForField(field, SchemaBuilder.bool(), convert), convert);
  }
}

/** Converts selected Oracle NUMBER(1) columns to Connect BOOLEAN values. */
export class NumberOneToBooleanConverter implements CustomConverter {
  private selectors: readonly RegExp[] = [];

  configure(properties: Readonly<Record<string, string>>): void {
    this.selectors = compileColumnSelectors(properties['selector'], 'NumberOneToBooleanConverter');
  }

  converterFor(
    field: Parameters<CustomConverter['converterFor']>[0],
    registration: Parameters<CustomConverter['converterFor']>[1],
  ): void {
    if (field.typeName().toUpperCase() !== 'NUMBER' || field.length() !== 1 ||
      !matchesColumn(this.selectors, field.dataCollection() + '.' + field.name())) {
      return;
    }

    const convert = (input: unknown): boolean | null => {
      if (input === null || input === undefined) {
        return nullValueForField(field, false, convert);
      }
      if (typeof input === 'boolean') return input;
      if (typeof input === 'number') return (Math.trunc(input) | 0) > 0;
      if (typeof input === 'bigint') return BigInt.asIntN(32, input) > 0n;
      if (typeof input === 'string') {
        if (/^[+-]?\d+$/.test(input)) {
          const parsed = Number(input);
          if (Number.isInteger(parsed) && parsed >= -2_147_483_648 && parsed <= 2_147_483_647) return parsed > 0;
        }
        return input.toLowerCase() === 'true';
      }
      return false;
    };
    registration.register(schemaForField(field, SchemaBuilder.bool(), convert), convert);
  }
}

/** Decodes selected Oracle RAW columns using a configured character set. */
export class RawToStringConverter implements CustomConverter {
  private selectors: readonly RegExp[] = [];
  private charset: TextEncoding = 'utf-8';

  configure(properties: Readonly<Record<string, string>>): void {
    this.selectors = compileColumnSelectors(properties['selector'], 'RawToStringConverter');
    const charset = properties['charset']?.trim();
    if (charset !== undefined && charset.length > 0) {
      if (!iconvLite.encodingExists(charset)) throw new ConnectDataError(`Unsupported RAW converter charset ${charset}`);
      this.charset = charset;
    }
  }

  converterFor(
    field: Parameters<CustomConverter['converterFor']>[0],
    registration: Parameters<CustomConverter['converterFor']>[1],
  ): void {
    if (field.typeName().toUpperCase() !== 'RAW' ||
      !matchesColumn(this.selectors, field.dataCollection() + '.' + field.name())) {
      return;
    }

    const convert = (input: unknown): string | null => {
      if (input === null || input === undefined) return nullValueForField(field, '', convert);
      if (typeof input === 'string') {
        if (/^EMPTY_BLOB\(\)$/i.test(input)) return field.isOptional() ? null : '';
        const hexToRaw = /^HEXTORAW\(\s*'([0-9a-f]*)'\s*\)$/i.exec(input);
        if (hexToRaw !== null) return iconvLite.decode(Buffer.from(hexToRaw[1]!, 'hex'), this.charset);
        return input;
      }
      if (input instanceof Uint8Array) return iconvLite.decode(Buffer.from(input), this.charset);
      return '';
    };
    registration.register(schemaForField(field, SchemaBuilder.string(), convert), convert);
  }
}

/** Replaces MySQL and MariaDB zero dates with configured temporal fallbacks. */
export class ZeroDateFallbackConverter implements CustomConverter {
  private properties: Readonly<Record<string, string>> = Object.freeze({});
  private targetTypes = new Set(['DATE', 'DATETIME', 'TIMESTAMP']);
  private selectors: readonly RegExp[] = [];
  private fallbackDate: number | null = null;
  private fallbackDatetimeMicros: bigint | null = null;
  private fallbackTimestamp: string | null = null;

  configure(properties: Readonly<Record<string, string>>): void {
    this.properties = properties;
    this.targetTypes = new Set((properties['target.types'] ?? 'DATE,DATETIME,TIMESTAMP')
      .split(',').map((type) => type.trim().toUpperCase()).filter((type) => type.length > 0));
    this.selectors = compileColumnSelectors(properties['selector'], 'ZeroDateFallbackConverter');
    this.fallbackDate = parseDateFallback(properties['fallback.date'], 'fallback.date');
    this.fallbackDatetimeMicros = parseDatetimeFallback(properties['fallback.datetime'], 'fallback.datetime');
    this.fallbackTimestamp = parseTimestampFallback(properties['fallback.timestamp'], 'fallback.timestamp');
  }

  converterFor(
    field: Parameters<CustomConverter['converterFor']>[0],
    registration: Parameters<CustomConverter['converterFor']>[1],
  ): void {
    const typeName = field.typeName().toUpperCase();
    if (!matchesColumn(this.selectors, field.dataCollection() + '.' + field.name())) return;
    if (typeName === 'DATE' && this.targetTypes.has('DATE')) {
      this.registerDate(field, registration);
    } else if (typeName === 'DATETIME' && this.targetTypes.has('DATETIME')) {
      this.registerDatetime(field, registration);
    } else if (typeName === 'TIMESTAMP' && this.targetTypes.has('TIMESTAMP')) {
      this.registerTimestamp(field, registration);
    }
  }

  private registerDate(
    field: Parameters<CustomConverter['converterFor']>[0],
    registration: Parameters<CustomConverter['converterFor']>[1],
  ): void {
    const fallback = this.columnFallback(field, this.fallbackDate,
      (value) => parseDateFallback(value, 'fallback.date'));
    const schema = SchemaBuilder.int32().name('io.debezium.time.Date').version(1);
    configureFallbackSchema(field, schema, fallback);
    registration.register(schema, (input) => {
      if (input === null || input === undefined) return fallback;
      if (input instanceof Date) {
        const epoch = dateToEpochDays(input);
        return epoch ?? fallback;
      }
      if (typeof input === 'number' && Number.isInteger(input)) return input;
      if (typeof input === 'string') return parseDateValue(input) ?? fallback;
      return fallback;
    });
  }

  private registerDatetime(
    field: Parameters<CustomConverter['converterFor']>[0],
    registration: Parameters<CustomConverter['converterFor']>[1],
  ): void {
    const fallbackMicros = this.columnFallback(field, this.fallbackDatetimeMicros,
      (value) => parseDatetimeFallback(value, 'fallback.datetime'));
    const microPrecision = (field.length() ?? -1) >= 4;
    const fallback = fallbackMicros === null ? null : microPrecision ? fallbackMicros : floorDivide(fallbackMicros, 1_000n);
    const schema = SchemaBuilder.int64()
      .name(microPrecision ? 'io.debezium.time.MicroTimestamp' : 'io.debezium.time.Timestamp')
      .version(1);
    configureFallbackSchema(field, schema, fallback);
    registration.register(schema, (input) => {
      if (input === null || input === undefined) return fallback;
      const valueMicros = dateTimeValueToMicros(input);
      if (valueMicros === null) return fallback;
      return microPrecision ? valueMicros : floorDivide(valueMicros, 1_000n);
    });
  }

  private registerTimestamp(
    field: Parameters<CustomConverter['converterFor']>[0],
    registration: Parameters<CustomConverter['converterFor']>[1],
  ): void {
    const fallback = this.columnFallback(field, this.fallbackTimestamp,
      (value) => parseTimestampFallback(value, 'fallback.timestamp'));
    const schema = SchemaBuilder.string().name('io.debezium.time.ZonedTimestamp').version(1);
    configureFallbackSchema(field, schema, fallback);
    registration.register(schema, (input) => {
      if (input === null || input === undefined) return fallback;
      const value = timestampValueToIso(input);
      return value ?? fallback;
    });
  }

  private columnFallback<T>(
    field: Parameters<CustomConverter['converterFor']>[0],
    fallback: T,
    parse: (value: string) => T,
  ): T {
    const columnProperty = `column.${field.dataCollection()}.${field.name()}.fallback`;
    const value = this.properties[columnProperty];
    return value === undefined ? fallback : parse(value);
  }
}

/** Adds Java-compatible built-in converter class names to a custom-converter factory registry. */
export function registerBuiltInCustomConverterFactories(
  registry: { register(name: string, factory: CustomConverterFactory, aliases?: readonly string[]): unknown },
): void {
  registry.register(BINLOG_TINYINT_ONE_TO_BOOLEAN_CONVERTER,
    () => new TinyIntOneToBooleanConverter(), [
    'TinyIntOneToBooleanConverter',
    MYSQL_TINYINT_ONE_TO_BOOLEAN_CONVERTER,
    ]);
  registry.register(ORACLE_NUMBER_ONE_TO_BOOLEAN_CONVERTER,
    () => new NumberOneToBooleanConverter(), ['NumberOneToBooleanConverter']);
  registry.register(ORACLE_RAW_TO_STRING_CONVERTER,
    () => new RawToStringConverter(), ['RawToStringConverter']);
  registry.register(BINLOG_ZERO_DATE_FALLBACK_CONVERTER,
    () => new ZeroDateFallbackConverter(), ['ZeroDateFallbackConverter']);
}

function compileColumnSelectors(value: string | undefined, converterName: string): readonly RegExp[] {
  if (value === undefined || value.trim().length === 0) return Object.freeze([]);
  return Object.freeze(value.split(',').map((pattern) => {
    const trimmed = pattern.trim();
    if (trimmed.length === 0) throw new ConnectDataError(`${converterName} selector cannot contain an empty pattern`);
    try {
      return compileWholeValueRegex(trimmed);
    } catch (error) {
      throw new ConnectDataError(`Invalid ${converterName} selector ${trimmed}`, { cause: error });
    }
  }));
}

function matchesColumn(selectors: readonly RegExp[], column: string): boolean {
  return selectors.length === 0 || selectors.some((selector) => selector.test(column));
}

function schemaForField<T>(
  field: Parameters<CustomConverter['converterFor']>[0],
  schema: SchemaBuilder,
  convert: (input: unknown) => T,
): SchemaBuilder {
  if (field.isOptional()) schema.optional();
  if (field.hasDefaultValue()) {
    const defaultValue = convert(field.defaultValue());
    if (defaultValue !== null || field.isOptional()) schema.defaultValue(defaultValue);
  }
  return schema;
}

function nullValueForField<T>(
  field: Parameters<CustomConverter['converterFor']>[0],
  fallback: T,
  convert: (input: unknown) => T | null,
): T | null {
  if (field.isOptional()) return null;
  if (field.hasDefaultValue() && field.defaultValue() !== null && field.defaultValue() !== undefined) {
    return convert(field.defaultValue());
  }
  return fallback;
}

function configureFallbackSchema<T>(
  field: Parameters<CustomConverter['converterFor']>[0],
  schema: SchemaBuilder,
  fallback: T | null,
): void {
  if (fallback === null) schema.optional();
  if (field.isOptional()) schema.optional();
  if (field.hasDefaultValue()) schema.defaultValue(fallback);
}

function parseDateFallback(value: string | undefined, property: string): number | null {
  if (isNullFallback(value)) return null;
  const parsed = typeof value === 'string' ? parseDateValue(value.trim()) : null;
  if (parsed === null) throw new ConnectDataError(`${property} must be NULL or a valid ISO date`);
  return parsed;
}

function parseDatetimeFallback(value: string | undefined, property: string): bigint | null {
  if (isNullFallback(value)) return null;
  if (typeof value !== 'string' || !/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/.test(value.trim())) {
    throw new ConnectDataError(`${property} must be NULL or a UTC date and time in yyyy-MM-dd HH:mm:ss format`);
  }
  const parsed = parseDateTimeValue(value.trim());
  if (parsed === null) throw new ConnectDataError(`${property} must be NULL or a valid UTC date and time`);
  return parsed;
}

function parseTimestampFallback(value: string | undefined, property: string): string | null {
  if (isNullFallback(value)) return null;
  if (typeof value !== 'string' || !/(?:Z|[+-]\d{2}:\d{2})$/i.test(value.trim())) {
    throw new ConnectDataError(`${property} must be NULL or an ISO-8601 date and time with an offset`);
  }
  const parsed = timestampValueToIso(value.trim());
  if (parsed === null) throw new ConnectDataError(`${property} must be NULL or a valid ISO-8601 date and time`);
  return parsed;
}

function isNullFallback(value: string | undefined): boolean {
  return value === undefined || value.trim().length === 0 || value.trim().toUpperCase() === 'NULL';
}

function parseDateValue(value: string): number | null {
  const match = /^(\d{4})-(\d{2})-(\d{2})$/.exec(value);
  if (match === null) return null;
  const milliseconds = utcMilliseconds(Number(match[1]), Number(match[2]), Number(match[3]));
  return milliseconds === null ? null : Math.floor(milliseconds / 86_400_000);
}

function dateToEpochDays(value: Date): number | null {
  if (!Number.isFinite(value.getTime())) return null;
  const milliseconds = utcMilliseconds(value.getUTCFullYear(), value.getUTCMonth() + 1, value.getUTCDate());
  return milliseconds === null ? null : Math.floor(milliseconds / 86_400_000);
}

function dateTimeValueToMicros(value: unknown): bigint | null {
  if (value instanceof Date) return Number.isFinite(value.getTime()) ? BigInt(value.getTime()) * 1_000n : null;
  if (typeof value === 'bigint') return value;
  if (typeof value === 'number') return Number.isFinite(value) ? BigInt(Math.trunc(value)) : null;
  return typeof value === 'string' ? parseDateTimeValue(value) : null;
}

function parseDateTimeValue(value: string): bigint | null {
  const match = /^(\d{4})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,6}))?$/.exec(value);
  if (match === null) return null;
  const milliseconds = utcMilliseconds(
    Number(match[1]), Number(match[2]), Number(match[3]), Number(match[4]), Number(match[5]), Number(match[6]),
  );
  if (milliseconds === null) return null;
  const fractionalMicros = BigInt((match[7] ?? '').padEnd(6, '0'));
  return BigInt(milliseconds) * 1_000n + fractionalMicros;
}

function timestampValueToIso(value: unknown): string | null {
  if (value instanceof Date) {
    if (!Number.isFinite(value.getTime())) return null;
    return formatUtcMicros(BigInt(value.getTime()) * 1_000n);
  }
  if (typeof value !== 'string' || value.startsWith('0000-00-00')) return null;
  const offsetMatch = /^(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?)(Z|[+-]\d{2}:\d{2})$/i.exec(value);
  if (offsetMatch === null) {
    const local = parseDateTimeValue(value);
    return local === null ? null : formatUtcMicros(local);
  }
  const local = parseDateTimeValue(`${offsetMatch[1]} ${offsetMatch[2]}`);
  if (local === null) return null;
  const offset = offsetMatch[3]!.toUpperCase();
  if (offset === 'Z') return formatUtcMicros(local);
  const hours = Number(offset.slice(1, 3));
  const minutes = Number(offset.slice(4, 6));
  if (hours > 18 || minutes > 59 || (hours === 18 && minutes !== 0)) return null;
  const offsetMicros = BigInt(hours * 60 + minutes) * 60_000_000n * (offset[0] === '+' ? 1n : -1n);
  return formatUtcMicros(local - offsetMicros);
}

function utcMilliseconds(
  year: number,
  month: number,
  day: number,
  hour = 0,
  minute = 0,
  second = 0,
  millisecond = 0,
): number | null {
  if (year < 1 || year > 9999 || month < 1 || month > 12 || day < 1 || day > 31 ||
    hour > 23 || minute > 59 || second > 59 || millisecond < 0 || millisecond > 999) return null;
  const date = new Date(0);
  date.setUTCFullYear(year, month - 1, day);
  date.setUTCHours(hour, minute, second, millisecond);
  if (date.getUTCFullYear() !== year || date.getUTCMonth() !== month - 1 || date.getUTCDate() !== day ||
    date.getUTCHours() !== hour || date.getUTCMinutes() !== minute || date.getUTCSeconds() !== second ||
    date.getUTCMilliseconds() !== millisecond) return null;
  return date.getTime();
}

function formatUtcMicros(value: bigint): string {
  const milliseconds = floorDivide(value, 1_000n);
  const date = new Date(Number(milliseconds));
  if (!Number.isFinite(date.getTime())) return '';
  const base = date.toISOString().replace(/\.\d{3}Z$/, '');
  const fractionalMicros = ((value % 1_000_000n) + 1_000_000n) % 1_000_000n;
  const fraction = fractionalMicros.toString().padStart(6, '0').replace(/0+$/, '');
  return `${base}${fraction.length === 0 ? '' : `.${fraction}`}Z`;
}

function floorDivide(dividend: bigint, divisor: bigint): bigint {
  const quotient = dividend / divisor;
  return dividend % divisor < 0n ? quotient - 1n : quotient;
}
