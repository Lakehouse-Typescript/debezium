import { ConnectDataError, Struct } from '../connect/data.js';
import { Envelope } from '../connect/envelope.js';
import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';
import { floorDivide, isoDate, parseZonedTimestamp, zoneOffsetNanos } from '../jdbc/values.js';

// Timestamps without a time zone hold a wall clock time as if it were UTC. Converting one gives the instant at which
// the configured time zone shows that wall clock time. Zoned types already are instants and only change their offset.
const SUPPORTED_LOGICAL_TYPES = new Set([
  'io.debezium.time.MicroTimestamp',
  'io.debezium.time.NanoTimestamp',
  'io.debezium.time.Timestamp',
  'io.debezium.time.ZonedTimestamp',
  'io.debezium.time.ZonedTime',
  'org.apache.kafka.connect.data.Timestamp',
]);
const UNSUPPORTED_LOGICAL_TYPES = new Set([
  'io.debezium.time.Date',
  'io.debezium.time.MicroTime',
  'io.debezium.time.NanoTime',
  'io.debezium.time.Time',
  'org.apache.kafka.connect.data.Date',
  'org.apache.kafka.connect.data.Time',
]);
const SOURCE_EPOCH_FIELDS = new Set(['ts_ms', 'ts_us', 'ts_ns']);
const FIXED_ZONE_PATTERN = /^([+-])(\d{2}):(\d{2})(?::(\d{2}))?$/;
const OFFSET_TIME_PATTERN = /^(\d{2}:\d{2}:\d{2})(?:\.(\d+))?(Z|[+-]\d{2}:\d{2}(?::\d{2})?)$/;
const SECTIONS = new Set(['before', 'after', 'source']);
// Leaves room to the limits of Date for the local time at the instant.
const MAX_DATE_MILLISECONDS = 8_639_000_000_000_000;
const GREGORIAN_CYCLE_MILLISECONDS = 12_622_780_800_000;
// PostgreSQL connectors represent infinity as these values, in microseconds and milliseconds.
const INFINITE_TIMESTAMPS = new Set([
  9_223_372_036_825_200_000n, -9_223_372_036_832_400_000n, 9_223_372_036_825_200n, -9_223_372_036_832_400n,
]);

interface Rule {
  readonly prefix: 'source' | 'topic' | null;
  readonly matchName: string;
  readonly fields: ReadonlySet<string>;
}

type MatchMode = 'all' | 'include' | 'exclude';

/** Converts Debezium timestamp logical fields and source epoch fields to a configured timezone. */
export class TimezoneConverter<R extends ConnectRecord<R>> implements Transformation<R> {
  private zone = 'UTC';
  private includeRules: readonly Rule[] = Object.freeze([]);
  private excludeRules: readonly Rule[] = Object.freeze([]);

  constructor(config: Readonly<Record<string, unknown>> = {}) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    this.zone = requiredString(config['converted.timezone'], 'converted.timezone');
    validateZone(this.zone);
    this.includeRules = parseRules(config['include.list'], 'include.list');
    this.excludeRules = parseRules(config['exclude.list'], 'exclude.list');
    if (this.includeRules.length > 0 && this.excludeRules.length > 0) {
      throw new ConnectDataError('include.list and exclude.list cannot both be configured');
    }
  }

  apply(record: R): R | null {
    if (!(record.value instanceof Struct) || !Envelope.isEnvelopeSchema(record.valueSchema)) return record;
    const value = record.value;
    const source = nestedStruct(value, 'source');
    const tableValue = source?.schema.field('table') === undefined ? null : source.get<unknown>('table');
    const table = typeof tableValue === 'string' ? tableValue : null;
    const topic = record.topic;
    const mode: MatchMode = this.includeRules.length > 0
      ? 'include'
      : this.excludeRules.length > 0 ? 'exclude' : 'all';
    const matchingRule = mode === 'all' ? null : findMatchingRule(
      mode === 'include' ? this.includeRules : this.excludeRules,
      topic,
      table,
    );

    if (mode === 'include' && matchingRule === null) return record;
    if (mode === 'exclude' && matchingRule !== null && matchingRule.fields.size === 0) return record;
    const fieldMode: MatchMode = matchingRule === null || matchingRule.fields.size === 0
      ? 'all'
      : mode;
    for (const sectionName of ['before', 'after', 'source'] as const) {
      const section = nestedStruct(value, sectionName);
      if (section === null) continue;
      const selectedFields = matchingRule === null ? new Set<string>() : fieldsForSection(matchingRule.fields, sectionName);
      this.convertStruct(sectionName, section, fieldMode, selectedFields);
    }

    return record.newRecord(
      record.topic,
      record.kafkaPartition,
      record.keySchema,
      record.key,
      record.valueSchema,
      value,
      record.timestamp,
      record.headers,
    );
  }

  close(): void {}

  private convertStruct(sectionName: string, value: Struct, mode: MatchMode, selectedFields: ReadonlySet<string>): void {
    for (const field of value.schema.fields) {
      const schemaName = field.schema.name;
      const epochField = sectionName === 'source' && SOURCE_EPOCH_FIELDS.has(field.name);
      if (schemaName === undefined && !epochField) continue;
      if (schemaName !== undefined && UNSUPPORTED_LOGICAL_TYPES.has(schemaName)) continue;
      const supportedType = schemaName !== undefined && SUPPORTED_LOGICAL_TYPES.has(schemaName);
      if (!supportedType && !epochField) continue;
      const selected = epochField
        ? mode === 'include' && selectedFields.has(field.name)
        : mode === 'all' || (mode === 'include'
          ? selectedFields.has(field.name)
          : !selectedFields.has(field.name));
      if (!selected) continue;
      const current = value.get<unknown>(field.name);
      if (current === null) continue;
      const converted = epochField
        ? convertSourceEpoch(field.name, current, this.zone)
        : convertLogicalTimestamp(schemaName!, current, this.zone);
      if (!Object.is(current, converted)) value.put(field.name, converted);
    }
  }
}

function parseRules(value: unknown, name: string): readonly Rule[] {
  if (value === undefined || value === null || value === '') return Object.freeze([]);
  const entries = typeof value === 'string'
    ? splitList(value)
    : Array.isArray(value) && value.every((entry) => typeof entry === 'string')
      ? value as string[]
      : null;
  if (entries === null) throw new ConnectDataError(`${name} must be a comma-separated list of rules`);
  return Object.freeze(entries.map((entry) => parseRule(entry, name)));
}

function parseRule(entry: string, listName: string): Rule {
  const parts = entry.split(':');
  let prefix: 'source' | 'topic' | null = null;
  let matchName: string;
  let fieldSpec: string | undefined;
  if (parts.length === 1) {
    matchName = parts[0]!.trim();
  } else if (parts.length === 2 && (parts[0]!.toLowerCase() === 'source' || parts[0]!.toLowerCase() === 'topic')) {
    prefix = parts[0]!.toLowerCase() as 'source' | 'topic';
    matchName = parts[1]!.trim();
  } else if (parts.length === 2) {
    matchName = parts[0]!.trim();
    fieldSpec = parts[1]!.trim();
  } else if (parts.length === 3 && (parts[0]!.toLowerCase() === 'source' || parts[0]!.toLowerCase() === 'topic')) {
    prefix = parts[0]!.toLowerCase() as 'source' | 'topic';
    matchName = parts[1]!.trim();
    fieldSpec = parts[2]!.trim();
  } else {
    throw new ConnectDataError(`${listName} rule ${entry} must use match, match:field, source:table, topic:topic, or source:table:field`);
  }
  if (matchName.length === 0 || (fieldSpec !== undefined && fieldSpec.length === 0)) {
    throw new ConnectDataError(`${listName} rules require a match name and field name`);
  }
  const fields = new Set<string>();
  if (fieldSpec !== undefined) {
    for (const field of fieldSpec.split(',')) {
      const candidate = field.trim();
      if (candidate.length === 0) throw new ConnectDataError(`${listName} rules cannot contain empty field names`);
      fields.add(candidate);
    }
  }
  return Object.freeze({ prefix, matchName, fields });
}

function splitList(value: string): string[] {
  return value.split(',').map((entry) => entry.trim()).filter((entry) => entry.length > 0);
}

function findMatchingRule(rules: readonly Rule[], topic: string | null, table: string | null): Rule | null {
  const topicRules = rules.filter((rule) => rule.prefix === 'topic' && rule.matchName === topic);
  if (topicRules.length > 0) return mergeRules(topicRules);
  const tableRules = rules.filter((rule) => rule.prefix === 'source' && rule.matchName === table);
  if (tableRules.length > 0) return mergeRules(tableRules);
  const unprefixedTopicRules = rules.filter((rule) => rule.prefix === null && rule.matchName === topic);
  if (unprefixedTopicRules.length > 0) return mergeRules(unprefixedTopicRules);
  const unprefixedTableRules = rules.filter((rule) => rule.prefix === null && rule.matchName === table);
  return unprefixedTableRules.length === 0 ? null : mergeRules(unprefixedTableRules);
}

function mergeRules(rules: readonly Rule[]): Rule {
  const first = rules[0]!;
  return Object.freeze({
    prefix: first.prefix,
    matchName: first.matchName,
    fields: new Set(rules.flatMap((rule) => [...rule.fields])),
  });
}

function fieldsForSection(fields: ReadonlySet<string>, sectionName: string): ReadonlySet<string> {
  const selected = new Set<string>();
  for (const field of fields) {
    const separator = field.indexOf('.');
    if (separator >= 0 && SECTIONS.has(field.slice(0, separator))) {
      if (field.slice(0, separator) === sectionName) selected.add(field.slice(separator + 1));
    } else if (sectionName === 'before' || sectionName === 'after') {
      selected.add(field);
    }
  }
  return selected;
}

function nestedStruct(value: Struct, fieldName: string): Struct | null {
  if (value.schema.field(fieldName) === undefined) return null;
  const nested = value.get<unknown>(fieldName);
  return nested instanceof Struct ? nested : null;
}

function convertLogicalTimestamp(schemaName: string, value: unknown, zone: string): unknown {
  if (schemaName === 'io.debezium.time.ZonedTimestamp') return convertZonedTimestamp(value, zone);
  if (schemaName === 'io.debezium.time.ZonedTime') return convertZonedTime(value, zone);
  if (schemaName === 'io.debezium.time.MicroTimestamp') {
    const epoch = readBigInt(value, schemaName);
    if (INFINITE_TIMESTAMPS.has(epoch)) return value;
    return epoch - BigInt(zoneOffsetOfLocal(zone, Number(epoch / 1000n))) * 1_000_000n;
  }
  if (schemaName === 'io.debezium.time.NanoTimestamp') {
    const epoch = readBigInt(value, schemaName);
    return epoch - BigInt(zoneOffsetOfLocal(zone, Number(epoch / 1_000_000n))) * 1_000_000_000n;
  }
  if (schemaName === 'io.debezium.time.Timestamp' || schemaName === 'org.apache.kafka.connect.data.Timestamp') {
    if (value instanceof Date) return new Date(value.getTime() - zoneOffsetOfLocal(zone, value.getTime()) * 1000);
    const epoch = readBigInt(value, schemaName);
    if (INFINITE_TIMESTAMPS.has(epoch)) return value;
    return epoch - BigInt(zoneOffsetOfLocal(zone, Number(epoch))) * 1000n;
  }
  return value;
}

function convertSourceEpoch(fieldName: string, value: unknown, zone: string): bigint {
  const epoch = readBigInt(value, `source.${fieldName}`);
  if (fieldName === 'ts_ms') {
    const instantMs = Number(epoch);
    return epoch + BigInt(zoneOffsetAt(zone, instantMs)) * 1000n;
  }
  if (fieldName === 'ts_us') {
    const instantMs = Number(epoch / 1000n);
    return epoch + BigInt(zoneOffsetAt(zone, instantMs)) * 1_000_000n;
  }
  const instantMs = Number(epoch / 1_000_000n);
  return epoch + BigInt(zoneOffsetAt(zone, instantMs)) * 1_000_000_000n;
}

function convertZonedTimestamp(value: unknown, zone: string): string {
  if (typeof value !== 'string') throw new ConnectDataError('ZonedTimestamp field must be a string');
  const instant = parseZonedTimestamp(value);
  if (instant === null) throw new ConnectDataError(`Invalid ZonedTimestamp value ${value}`);
  const offset = zoneOffsetAt(zone, Number(floorDivide(instant, 1_000_000n)));
  const localSeconds = floorDivide(instant, 1_000_000_000n) + BigInt(offset);
  const days = floorDivide(localSeconds, 86_400n);
  const fraction = /\.\d+/.exec(value)?.[0] ?? '';
  return `${isoDate(days)}T${clockText(Number(localSeconds - days * 86_400n))}${fraction}${formatOffset(offset)}`;
}

function convertZonedTime(value: unknown, zone: string): string {
  if (typeof value !== 'string') throw new ConnectDataError('ZonedTime field must be a string');
  const match = OFFSET_TIME_PATTERN.exec(value);
  if (match === null) throw new ConnectDataError(`Invalid ZonedTime value ${value}`);
  const targetOffset = zoneOffsetAt(zone, Date.now());
  const sourceOffset = match[3] === 'Z' ? 0 : parseFixedOffset(match[3]!);
  const seconds = parseClock(match[1]!);
  const shifted = modulo(seconds - sourceOffset + targetOffset, 86_400);
  return `${clockText(shifted)}${match[2] === undefined ? '' : `.${match[2]}`}${formatOffset(targetOffset)}`;
}

function readBigInt(value: unknown, name: string): bigint {
  if (typeof value === 'bigint') return value;
  if (typeof value === 'number' && Number.isSafeInteger(value)) return BigInt(value);
  throw new ConnectDataError(`${name} value must be a bigint or safe integer`);
}

function validateZone(zone: string): void {
  const fixed = FIXED_ZONE_PATTERN.exec(zone);
  if (fixed !== null) {
    parseFixedOffset(zone);
    return;
  }
  try {
    new Intl.DateTimeFormat('en-US', { timeZone: zone }).format(0);
  } catch (error) {
    throw new ConnectDataError('converted.timezone must be an IANA timezone or a UTC offset such as +08:00', { cause: error });
  }
}

function zoneOffsetAt(zone: string, epochMilliseconds: number): number {
  if (FIXED_ZONE_PATTERN.test(zone)) return parseFixedOffset(zone);
  // Time zone rules repeat every 400 years, which gives the offset for instants after the last Date.
  const instant = epochMilliseconds > MAX_DATE_MILLISECONDS
    ? GREGORIAN_CYCLE_MILLISECONDS + epochMilliseconds % GREGORIAN_CYCLE_MILLISECONDS
    : Math.max(Math.floor(epochMilliseconds), -MAX_DATE_MILLISECONDS);
  return Number(zoneOffsetNanos(zone, BigInt(instant) * 1_000_000n) / 1_000_000_000n);
}

/** Returns the offset in effect at a wall clock time, like Java's ZoneRules.getOffset(LocalDateTime). */
function zoneOffsetOfLocal(zone: string, localMilliseconds: number): number {
  const before = zoneOffsetAt(zone, localMilliseconds - 86_400_000);
  const after = zoneOffsetAt(zone, localMilliseconds + 86_400_000);
  const isAfterTransition = zoneOffsetAt(zone, localMilliseconds - before * 1000) !== before &&
    zoneOffsetAt(zone, localMilliseconds - after * 1000) === after;
  return isAfterTransition ? after : before;
}

function parseFixedOffset(value: string): number {
  const match = FIXED_ZONE_PATTERN.exec(value);
  if (match === null) throw new ConnectDataError(`Invalid UTC offset ${value}`);
  const hours = Number(match[2]);
  const minutes = Number(match[3]);
  const seconds = Number(match[4] ?? 0);
  if (hours > 18 || minutes > 59 || seconds > 59 || (hours === 18 && (minutes !== 0 || seconds !== 0))) {
    throw new ConnectDataError(`Invalid UTC offset ${value}`);
  }
  const sign = match[1] === '-' ? -1 : 1;
  return sign * (hours * 3600 + minutes * 60 + seconds);
}

function clockText(seconds: number): string {
  return `${twoDigits(Math.floor(seconds / 3600))}:${twoDigits(Math.floor((seconds % 3600) / 60))}:${twoDigits(seconds % 60)}`;
}

function formatOffset(seconds: number): string {
  if (seconds === 0) return 'Z';
  const sign = seconds < 0 ? '-' : '+';
  const absolute = Math.abs(seconds);
  const hours = Math.floor(absolute / 3600);
  const minutes = Math.floor((absolute % 3600) / 60);
  const remainderSeconds = absolute % 60;
  return `${sign}${twoDigits(hours)}:${twoDigits(minutes)}${remainderSeconds === 0 ? '' : `:${twoDigits(remainderSeconds)}`}`;
}

function parseClock(value: string): number {
  const [hour, minute, second] = value.split(':').map(Number);
  if (hour! > 23 || minute! > 59 || second! > 59) throw new ConnectDataError(`Invalid time ${value}`);
  return hour! * 3600 + minute! * 60 + second!;
}

function modulo(value: number, divisor: number): number {
  return ((value % divisor) + divisor) % divisor;
}

function twoDigits(value: number): string {
  return String(value).padStart(2, '0');
}

function requiredString(value: unknown, name: string): string {
  if (typeof value !== 'string' || value.trim().length === 0) throw new ConnectDataError(`${name} is required`);
  return value.trim();
}
