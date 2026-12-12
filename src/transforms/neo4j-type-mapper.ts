import { ConnectDataError, Schema, Struct } from '../connect/data.js';

export interface ConvertedNeo4jValue {
  readonly schema: Schema;
  readonly value: unknown;
}

const OPTIONAL_BOOLEAN = Schema.primitive('boolean', { optional: true });
const OPTIONAL_INT64 = Schema.primitive('int64', { optional: true });
const OPTIONAL_FLOAT64 = Schema.primitive('float64', { optional: true });
const OPTIONAL_STRING = Schema.primitive('string', { optional: true });
const OPTIONAL_BYTES = Schema.primitive('bytes', { optional: true });

/** Maps the Neo4j source connector's EXTENDED property union into relational Connect columns. */
export function convertNeo4jProperty(property: Struct): ConvertedNeo4jValue {
  const type = getString(property, 'type');
  if (type === null) {
    throw new ConnectDataError(`Neo4j property value is missing its 'type' discriminator; not a Neo4jPropertyType union struct: ${property.schema.name ?? '<anonymous>'}`);
  }
  switch (type) {
    case 'B': return { schema: OPTIONAL_BOOLEAN, value: slot(property, 'B') };
    case 'I64': return { schema: OPTIONAL_INT64, value: slot(property, 'I64') };
    case 'F64': return { schema: OPTIONAL_FLOAT64, value: slot(property, 'F64') };
    case 'S': return { schema: OPTIONAL_STRING, value: slot(property, 'S') };
    case 'BA': return { schema: OPTIONAL_BYTES, value: slot(property, 'BA') };
    case 'TLD': return {
      schema: Schema.primitive('int32', { name: 'io.debezium.time.Date', version: 1, optional: true }),
      value: epochDay(getString(property, type)),
    };
    case 'TLDT': return {
      schema: Schema.primitive('int64', { name: 'io.debezium.time.Timestamp', version: 1, optional: true }),
      value: epochMillis(getString(property, type)),
    };
    case 'TLT': return {
      schema: Schema.primitive('int64', { name: 'io.debezium.time.MicroTime', version: 1, optional: true }),
      value: microOfDay(getString(property, type)),
    };
    case 'TZDT': return {
      schema: Schema.primitive('string', { name: 'io.debezium.time.ZonedTimestamp', version: 1, optional: true }),
      value: slot(property, type),
    };
    case 'TOT': return {
      schema: Schema.primitive('string', { name: 'io.debezium.time.ZonedTime', version: 1, optional: true }),
      value: slot(property, type),
    };
    case 'TD': return { schema: OPTIONAL_STRING, value: durationToIso(asStruct(slot(property, type), type)) };
    case 'SP': return { schema: OPTIONAL_STRING, value: jsonOrNull(pointToMap(asStruct(slot(property, type), type))) };
    case 'LB':
    case 'LI64':
    case 'LF64':
    case 'LS': {
      const field = property.schema.field(type);
      if (field === undefined) throw new ConnectDataError(`Neo4j property union has no ${type} schema field`);
      return { schema: optionalSchema(field.schema), value: slot(property, type) };
    }
    case 'LTD': {
      const values = slot(property, type);
      if (values === null) return { schema: OPTIONAL_STRING, value: null };
      if (!Array.isArray(values)) throw new ConnectDataError('Neo4j LTD property must be an array');
      return {
        schema: OPTIONAL_STRING,
        value: stringifyJson(values.map((value) => durationToIso(asStruct(value, type)))),
      };
    }
    case 'LSP': {
      const values = slot(property, type);
      if (values === null) return { schema: OPTIONAL_STRING, value: null };
      if (!Array.isArray(values)) throw new ConnectDataError('Neo4j LSP property must be an array');
      return {
        schema: OPTIONAL_STRING,
        value: stringifyJson(values.map((value) => pointToMap(asStruct(value, type)))),
      };
    }
    case 'LTLD':
    case 'LTLDT':
    case 'LTLT':
    case 'LZDT':
    case 'LTOT':
      return { schema: OPTIONAL_STRING, value: jsonOrNull(slot(property, type)) };
    default:
      return { schema: OPTIONAL_STRING, value: jsonOrNull(slot(property, type)) };
  }
}

export function optionalSchema(schema: Schema): Schema {
  return schema.optional ? schema : schema.withOptional();
}

export function requiredSchema(schema: Schema): Schema {
  return schema.optional ? schema.withOptional(false) : schema;
}

function epochDay(value: string | null): number | null {
  if (value === null) return null;
  if (!/^\d{4}-\d{2}-\d{2}$/.test(value)) throw new ConnectDataError(`Invalid Neo4j local date ${value}`);
  const millis = Date.parse(`${value}T00:00:00.000Z`);
  if (!Number.isFinite(millis) || new Date(millis).toISOString().slice(0, 10) !== value) {
    throw new ConnectDataError(`Invalid Neo4j local date ${value}`);
  }
  return millis / 86_400_000;
}

function epochMillis(value: string | null): bigint | null {
  if (value === null) return null;
  const local = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?$/;
  if (!local.test(value)) throw new ConnectDataError(`Invalid Neo4j local datetime ${value}`);
  const millis = Date.parse(`${value}Z`);
  if (!Number.isFinite(millis)) throw new ConnectDataError(`Invalid Neo4j local datetime ${value}`);
  return BigInt(millis);
}

function microOfDay(value: string | null): bigint | null {
  if (value === null) return null;
  const match = /^(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?$/.exec(value);
  if (match === null) throw new ConnectDataError(`Invalid Neo4j local time ${value}`);
  const hours = Number(match[1]);
  const minutes = Number(match[2]);
  const seconds = Number(match[3]);
  if (hours > 23 || minutes > 59 || seconds > 59) throw new ConnectDataError(`Invalid Neo4j local time ${value}`);
  const fraction = BigInt((match[4] ?? '').padEnd(9, '0')) / 1_000n;
  return BigInt(hours * 3_600 + minutes * 60 + seconds) * 1_000_000n + fraction;
}

function durationToIso(value: Struct | null): string | null {
  if (value === null) return null;
  const months = toBigInt(value.get('months'));
  const days = toBigInt(value.get('days'));
  const seconds = toBigInt(value.get('seconds'));
  const nanosValue = value.get('nanoseconds');
  if (typeof nanosValue !== 'number' || !Number.isInteger(nanosValue)) {
    throw new ConnectDataError('Neo4j duration nanoseconds must be an integer');
  }
  let period = 'P';
  if (months !== 0n) period += `${months}M`;
  if (days !== 0n) period += `${days}D`;
  if (period === 'P') period = 'P0D';

  const totalNanos = seconds * 1_000_000_000n + BigInt(nanosValue);
  return period + durationTimePart(totalNanos);
}

function durationTimePart(totalNanos: bigint): string {
  if (totalNanos === 0n) return 'T0S';
  const negative = totalNanos < 0n;
  let remaining = negative ? -totalNanos : totalNanos;
  const hours = remaining / 3_600_000_000_000n;
  remaining %= 3_600_000_000_000n;
  const minutes = remaining / 60_000_000_000n;
  remaining %= 60_000_000_000n;
  const seconds = remaining / 1_000_000_000n;
  const nanos = remaining % 1_000_000_000n;
  let parts = 'T';
  if (hours !== 0n) parts += `${hours}H`;
  if (minutes !== 0n) parts += `${minutes}M`;
  if (seconds !== 0n || nanos !== 0n || (hours === 0n && minutes === 0n)) {
    const fraction = nanos === 0n ? '' : `.${nanos.toString().padStart(9, '0').replace(/0+$/, '')}`;
    parts += `${seconds === 0n && negative ? '-0' : seconds}${fraction}S`;
  }
  return negative && (hours !== 0n || minutes !== 0n) ? `-${parts}` : parts;
}

function pointToMap(value: Struct | null): Record<string, unknown> | null {
  if (value === null) return null;
  const point: Record<string, unknown> = {
    srid: value.get('srid'),
    x: value.get('x'),
    y: value.get('y'),
  };
  if (value.schema.field('z') !== undefined && value.get('z') !== null) point['z'] = value.get('z');
  return point;
}

function slot(property: Struct, name: string): unknown {
  return property.schema.field(name) === undefined ? null : property.get(name);
}

function getString(value: Struct, name: string): string | null {
  const item = slot(value, name);
  if (item === null) return null;
  if (typeof item !== 'string') throw new ConnectDataError(`Neo4j property field ${name} must be a string`);
  return item;
}

function asStruct(value: unknown, name: string): Struct | null {
  if (value === null) return null;
  if (!(value instanceof Struct)) throw new ConnectDataError(`Neo4j ${name} property must be a struct`);
  return value;
}

function toBigInt(value: unknown): bigint {
  if (typeof value === 'bigint') return value;
  if (typeof value === 'number' && Number.isSafeInteger(value)) return BigInt(value);
  throw new ConnectDataError('Neo4j duration values must be safe integers or bigint values');
}

function jsonOrNull(value: unknown): string | null {
  return value === null ? null : stringifyJson(toPlain(value));
}

function toPlain(value: unknown): unknown {
  if (value === null || typeof value !== 'object') return value;
  if (value instanceof Uint8Array) return Buffer.from(value).toString('base64');
  if (value instanceof Date) return value.toISOString();
  if (value instanceof Struct) {
    const result: Record<string, unknown> = {};
    for (const field of value.schema.fields) {
      const member = value.get(field.name);
      if (member !== null) result[field.name] = toPlain(member);
    }
    return result;
  }
  if (value instanceof Map) {
    const result: Record<string, unknown> = {};
    for (const [key, member] of value) result[String(key)] = toPlain(member);
    return result;
  }
  if (Array.isArray(value)) return value.map(toPlain);
  const result: Record<string, unknown> = {};
  for (const [key, member] of Object.entries(value)) result[key] = toPlain(member);
  return result;
}

function stringifyJson(value: unknown): string {
  const encoded = encodeJson(value);
  if (encoded === undefined) throw new ConnectDataError('Neo4j property value could not be serialized as JSON');
  return encoded;
}

function encodeJson(value: unknown): string | undefined {
  if (value === null) return 'null';
  if (typeof value === 'string' || typeof value === 'boolean') return JSON.stringify(value);
  if (typeof value === 'bigint') return value.toString();
  if (typeof value === 'number') return Number.isFinite(value) ? JSON.stringify(value) : 'null';
  if (value instanceof Uint8Array) return JSON.stringify(Buffer.from(value).toString('base64'));
  if (value instanceof Date) return JSON.stringify(value.toISOString());
  if (Array.isArray(value)) return `[${value.map((member) => encodeJson(member) ?? 'null').join(',')}]`;
  if (value instanceof Map) {
    const plain = Object.fromEntries([...value].map(([key, member]) => [String(key), member]));
    return encodeJson(plain);
  }
  if (typeof value === 'object') {
    const entries = Object.entries(value).filter(([, member]) => member !== undefined);
    return `{${entries.map(([key, member]) => `${JSON.stringify(key)}:${encodeJson(member) ?? 'null'}`).join(',')}}`;
  }
  return undefined;
}
