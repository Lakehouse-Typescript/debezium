import { ConnectDataError, Struct } from '../connect/data.js';
import { Envelope } from '../connect/envelope.js';
import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';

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
const OFFSET_DATE_TIME_PATTERN = /^(\d{4,6}-\d{2}-\d{2})T(\d{2}:\d{2}:\d{2})(?:\.(\d+))?(Z|[+-]\d{2}:\d{2}(?::\d{2})?)$/;
const OFFSET_TIME_PATTERN = /^(\d{2}:\d{2}:\d{2})(?:\.(\d+))?(Z|[+-]\d{2}:\d{2}(?::\d{2})?)$/;
const SECTIONS = new Set(['before', 'after', 'source']);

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
      const selected = mode === 'all' || (mode === 'include'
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
    const offset = zoneOffsetAt(zone, Number(epoch / 1000n));
    return epoch + BigInt(offset) * 1_000_000n;
  }
  if (schemaName === 'io.debezium.time.NanoTimestamp') {
    const epoch = readBigInt(value, schemaName);
    const offset = zoneOffsetAt(zone, Number(epoch / 1_000_000n));
    return epoch + BigInt(offset) * 1_000_000_000n;
  }
  if (schemaName === 'io.debezium.time.Timestamp') {
    if (value instanceof Date) return new Date(value.getTime() + zoneOffsetAt(zone, value.getTime()) * 1000);
    const epoch = readBigInt(value, schemaName);
    return epoch + BigInt(zoneOffsetAt(zone, Number(epoch))) * 1000n;
  }
  if (schemaName === 'org.apache.kafka.connect.data.Timestamp') {
    if (value instanceof Date) return new Date(value.getTime() + zoneOffsetAt(zone, value.getTime()) * 1000);
    const epoch = readBigInt(value, schemaName);
    return epoch + BigInt(zoneOffsetAt(zone, Number(epoch))) * 1000n;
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
  const match = OFFSET_DATE_TIME_PATTERN.exec(value);
  const instant = Date.parse(value);
  if (match === null || !Number.isFinite(instant)) throw new ConnectDataError(`Invalid ZonedTimestamp value ${value}`);
  const parts = zonedParts(zone, instant);
  const offset = formatOffset(zoneOffsetAt(zone, instant));
  return `${parts.date}T${parts.time}${match[3] === undefined ? '' : `.${match[3]}`}${offset}`;
}

function convertZonedTime(value: unknown, zone: string): string {
  if (typeof value !== 'string') throw new ConnectDataError('ZonedTime field must be a string');
  const match = OFFSET_TIME_PATTERN.exec(value);
  if (match === null) throw new ConnectDataError(`Invalid ZonedTime value ${value}`);
  const targetOffset = zoneOffsetAt(zone, Date.now());
  const sourceOffset = match[3] === 'Z' ? 0 : parseFixedOffset(match[3]!);
  const seconds = parseClock(match[1]!);
  const shifted = modulo(seconds - sourceOffset + targetOffset, 86_400);
  const hour = Math.floor(shifted / 3600);
  const minute = Math.floor((shifted % 3600) / 60);
  const second = shifted % 60;
  const localTime = `${twoDigits(hour)}:${twoDigits(minute)}:${twoDigits(second)}`;
  return `${localTime}${match[2] === undefined ? '' : `.${match[2]}`}${formatOffset(targetOffset)}`;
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
  const fixed = FIXED_ZONE_PATTERN.exec(zone);
  if (fixed !== null) return parseFixedOffset(zone);
  if (!Number.isFinite(epochMilliseconds) || Math.abs(epochMilliseconds) > 8.64e15) {
    throw new ConnectDataError('Timestamp is outside the supported timezone conversion range');
  }
  const instant = new Date(epochMilliseconds);
  const parts = new Intl.DateTimeFormat('en-CA', {
    timeZone: zone,
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hourCycle: 'h23',
  }).formatToParts(instant);
  const values = new Map(parts.map((part) => [part.type, part.value]));
  const localAsUtc = Date.UTC(
    Number(values.get('year')),
    Number(values.get('month')) - 1,
    Number(values.get('day')),
    Number(values.get('hour')),
    Number(values.get('minute')),
    Number(values.get('second')),
  );
  return Math.round((localAsUtc - Math.floor(epochMilliseconds / 1000) * 1000) / 1000);
}

function zonedParts(zone: string, epochMilliseconds: number): { readonly date: string; readonly time: string } {
  const instant = new Date(epochMilliseconds);
  const parts = new Intl.DateTimeFormat('en-CA', {
    timeZone: zone,
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hourCycle: 'h23',
  }).formatToParts(instant);
  const values = new Map(parts.map((part) => [part.type, part.value]));
  return {
    date: `${values.get('year')}-${values.get('month')}-${values.get('day')}`,
    time: `${values.get('hour')}:${values.get('minute')}:${values.get('second')}`,
  };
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

function formatOffset(seconds: number): string {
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
