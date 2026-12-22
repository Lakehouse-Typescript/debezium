import { Buffer } from 'node:buffer';
import { Envelope, type OperationCode } from '../connect/envelope.js';
import { JsonNumber, parseConnectJson, stringifyConnectJson } from '../connect/converter.js';
import { ConnectDataError, Schema, SchemaBuilder, Struct } from '../connect/data.js';
import { SourceRecord } from '../connect/record.js';
import { eventTimestampValues } from '../connect/timestamp.js';
import type { CockroachTableId } from './changefeed.js';

export interface CockroachColumnDefinition {
  readonly name: string;
  readonly typeName: string;
  readonly userDefinedTypeName?: string;
  readonly nullable: boolean;
  readonly numericScale?: number;
}

export interface CockroachTableDefinition extends CockroachTableId {
  readonly columns: readonly CockroachColumnDefinition[];
  readonly primaryKey: readonly string[];
  readonly valueColumnNames?: readonly string[];
}

export interface CockroachTableSchemas {
  readonly table: CockroachTableDefinition;
  readonly keySchema: Schema | null;
  readonly rowSchema: Schema;
  readonly beforeSchema: Schema;
  readonly sourceSchema: Schema;
  readonly envelope: Envelope;
}

export interface CockroachRecordContext {
  readonly sourcePartition: Readonly<Record<string, unknown>>;
  readonly sourceOffset: Readonly<Record<string, unknown>>;
  readonly topicPrefix: string;
  readonly resolvedTimestamp: string | null;
  readonly sourceTimestampMs?: bigint;
  readonly sourceTimestampNanos?: bigint;
  readonly tombstonesOnDelete: boolean;
}

export type CockroachChangefeedValue = Readonly<Record<string, unknown>>;

export function parseCockroachChangefeedJson(value: string | Uint8Array): CockroachChangefeedValue {
  const parsed = parseConnectJson(typeof value === 'string' ? Buffer.from(value, 'utf8') : value);
  if (!isRecord(parsed)) throw new ConnectDataError('CockroachDB changefeed value must be a JSON object');
  return parsed;
}

export function buildCockroachTableSchemas(table: CockroachTableDefinition): CockroachTableSchemas {
  const topic = `${table.database}.${table.schema}.${table.table}`;
  const rowBuilder = SchemaBuilder.struct().name(schemaName(`${topic}.Value`));
  const valueColumns = table.valueColumnNames === undefined
    ? table.columns
    : table.columns.filter((column) => table.valueColumnNames!.includes(column.name));
  for (const column of valueColumns) {
    const schema = schemaForColumn(column);
    rowBuilder.field(column.name, schema);
  }
  const rowSchema = rowBuilder.optional().build();
  const beforeSchema = rowSchema;
  let keySchema: Schema | null = null;
  if (table.primaryKey.length > 0) {
    const keyBuilder = SchemaBuilder.struct().name(schemaName(`${topic}.Key`));
    for (const name of table.primaryKey) {
      const column = table.columns.find((candidate) => candidate.name === name);
      if (column === undefined) throw new ConnectDataError(`CockroachDB primary key column ${name} is missing from ${topic}`);
      const schema = schemaForColumn(column);
      keyBuilder.field(name, schema);
    }
    keySchema = keyBuilder.build();
  }

  const sourceSchema = cockroachSourceSchema();
  const envelope = Envelope.fromSchema(
    Schema.struct([
      { name: 'before', schema: beforeSchema },
      { name: 'after', schema: rowSchema },
      { name: 'source', schema: sourceSchema },
      { name: 'transaction', schema: optionalTransactionSchema() },
      { name: 'op', schema: Schema.STRING_SCHEMA },
      { name: 'ts_ms', schema: Schema.primitive('int64', { optional: true }) },
      { name: 'ts_us', schema: Schema.primitive('int64', { optional: true }) },
      { name: 'ts_ns', schema: Schema.primitive('int64', { optional: true }) },
    ], { name: schemaName(`${topic}.Envelope`), version: Envelope.SCHEMA_VERSION }),
  );
  return Object.freeze({ table, keySchema, rowSchema, beforeSchema, sourceSchema, envelope });
}

export function createCockroachSourceRecords(
  schemas: CockroachTableSchemas,
  keyJson: string | Uint8Array | null,
  value: CockroachChangefeedValue,
  context: CockroachRecordContext,
): readonly SourceRecord[] {
  const payload = payloadOf(value);
  const operation = operationCode(payload.op, payload.after, payload.before);
  const updated = typeof payload.updated === 'string' ? payload.updated
    : isRecord(payload.source) && typeof payload.source.ts_hlc === 'string' ? payload.source.ts_hlc : null;
  const processingTimestampMs = BigInt(Date.now());
  const eventTimes = eventTimestampValues(processingTimestampMs);
  const keyObject = parseKey(keyJson, schemas.table.primaryKey);
  const source = sourceStruct(
    schemas.sourceSchema,
    schemas.table,
    context,
    context.sourceTimestampMs ?? 0n,
    context.sourceTimestampNanos ?? (context.sourceTimestampMs ?? 0n) * 1_000_000n,
    operation,
    updated,
  );
  const envelopeValue = new Struct(schemas.envelope.schema);
  const key = schemas.keySchema === null || keyObject === null
    ? null
    : objectStruct(schemas.keySchema, keyObject, schemas.table.columns);
  if (isRecord(payload.before)) {
    envelopeValue.put('before', objectStruct(schemas.beforeSchema, payload.before, schemas.table.columns, true));
  } else if ((operation === 'u' || operation === 'd') && keyObject !== null) {
    envelopeValue.put('before', objectStruct(schemas.beforeSchema, keyObject, schemas.table.columns, true));
  }
  if (isRecord(payload.after)) {
    envelopeValue.put('after', objectStruct(schemas.rowSchema, payload.after, schemas.table.columns));
  }
  envelopeValue
    .put('source', source)
    .put('op', operation);
  envelopeValue
    .put('ts_ms', eventTimes.milliseconds)
    .put('ts_us', eventTimes.microseconds)
    .put('ts_ns', eventTimes.nanoseconds);
  const base = {
    sourcePartition: context.sourcePartition,
    sourceOffset: context.sourceOffset,
    topic: `${context.topicPrefix}.${schemas.table.database}.${schemas.table.schema}.${schemas.table.table}`,
    keySchema: key === null ? null : schemas.keySchema,
    key,
    timestamp: Number(processingTimestampMs),
  } as const;
  const eventRecord = new SourceRecord({ ...base, valueSchema: schemas.envelope.schema, value: envelopeValue });
  if (operation !== 'd' || context.tombstonesOnDelete === false || key === null) return Object.freeze([eventRecord]);
  return Object.freeze([
    eventRecord,
    new SourceRecord({ ...base, valueSchema: null, value: null }),
  ]);
}

export function isCockroachResolvedValue(value: CockroachChangefeedValue): boolean {
  return typeof payloadOf(value).resolved === 'string';
}

export function parseCockroachTimestamp(value: string | null): { readonly epochSeconds: bigint; readonly nanoseconds: number } | null {
  if (value === null) return null;
  const hlc = /^(\d+)(?:\.(\d+))?$/.exec(value);
  if (hlc !== null && (hlc[1]!.length >= 12 || (hlc[2] !== undefined && hlc[2].length >= 10))) {
    const wallTimeNanos = BigInt(hlc[1]!);
    return Object.freeze({
      epochSeconds: wallTimeNanos / 1_000_000_000n,
      nanoseconds: Number(wallTimeNanos % 1_000_000_000n),
    });
  }
  const hasZone = /(?:Z|[+-]\d\d(?::?\d\d)?)$/i.test(value);
  const iso = Date.parse(hasZone ? value : `${value}Z`);
  if (Number.isFinite(iso)) {
    const fraction = /\.(\d+)(?:Z|[+-]\d\d(?::?\d\d)?)?$/i.exec(value)?.[1] ?? '';
    const nanoseconds = fraction.length === 0
      ? ((iso % 1_000) + 1_000) % 1_000 * 1_000_000
      : Number((fraction + '000000000').slice(0, 9));
    return Object.freeze({ epochSeconds: BigInt(Math.floor(iso / 1_000)), nanoseconds });
  }
  if (hlc === null) throw new ConnectDataError(`Invalid CockroachDB HLC timestamp ${value}`);
  const wallTimeNanos = BigInt(hlc[1]!);
  return Object.freeze({
    epochSeconds: wallTimeNanos / 1_000_000_000n,
    nanoseconds: Number(wallTimeNanos % 1_000_000_000n),
  });
}

function sourceStruct(
  schema: Schema,
  table: CockroachTableDefinition,
  context: CockroachRecordContext,
  sourceTimestampMs: bigint,
  sourceTimestampNanos: bigint,
  operation: OperationCode,
  hlc: string | null,
): Struct {
  const snapshot = operation === 'r' ? 'true' : null;
  return new Struct(schema)
    .put('version', '3.7.1.Final')
    .put('connector', 'cockroachdb')
    .put('name', context.topicPrefix)
    .put('ts_ms', sourceTimestampMs)
    .put('ts_us', sourceTimestampNanos / 1_000n)
    .put('snapshot', snapshot)
    .put('db', table.database)
    .put('schema', table.schema)
    .put('table', table.table)
    .put('cluster', context.topicPrefix)
    .put('resolved_ts', context.resolvedTimestamp)
    .put('ts_hlc', hlc)
    .put('ts_ns', sourceTimestampNanos);
}

function cockroachSourceSchema(): Schema {
  return Schema.struct([
    { name: 'version', schema: Schema.STRING_SCHEMA },
    { name: 'connector', schema: Schema.STRING_SCHEMA },
    { name: 'name', schema: Schema.STRING_SCHEMA },
    { name: 'ts_ms', schema: Schema.primitive('int64') },
    { name: 'ts_us', schema: Schema.primitive('int64', { optional: true }) },
    { name: 'snapshot', schema: optionalStringSchema() },
    { name: 'db', schema: Schema.STRING_SCHEMA },
    { name: 'schema', schema: optionalStringSchema() },
    { name: 'table', schema: optionalStringSchema() },
    { name: 'cluster', schema: optionalStringSchema() },
    { name: 'resolved_ts', schema: optionalStringSchema() },
    { name: 'ts_hlc', schema: optionalStringSchema() },
    { name: 'ts_ns', schema: Schema.primitive('int64', { optional: true }) },
  ], { name: 'io.debezium.connector.cockroachdb.Source', version: 1 });
}

function objectStruct(
  schema: Schema,
  object: Readonly<Record<string, unknown>>,
  columns: readonly CockroachColumnDefinition[],
  allowMissingAsNull = false,
): Struct {
  const struct = new Struct(schema);
  for (const field of schema.fields) {
    const column = columns.find((candidate) => candidate.name === field.name);
    if (column === undefined) continue;
    const raw = object[field.name];
    if (raw === undefined && !allowMissingAsNull) {
      throw new ConnectDataError(`CockroachDB changefeed row is missing column ${field.name}`);
    }
    const value = raw === undefined ? null : convertColumnValue(raw, column, field.schema);
    struct.put(field.name, value);
  }
  return struct;
}

function convertColumnValue(value: unknown, column: CockroachColumnDefinition, schema: Schema): unknown {
  if (value === null) return null;
  const typeName = (column.userDefinedTypeName ?? column.typeName).toUpperCase();
  const numberText = value instanceof JsonNumber ? value.value : typeof value === 'number' ? String(value) : null;
  if (/^(BOOL|BOOLEAN)$/.test(typeName)) return value === true || value === 'true';
  if (/^(INT2|SMALLINT|SMALLSERIAL)$/.test(typeName)) return toInteger(value, 16);
  if (/^(INT4|INT|INTEGER|SERIAL)$/.test(typeName)) return toInteger(value, 32);
  if (/^(INT8|BIGINT|BIGSERIAL)$/.test(typeName)) return BigInt(numberText ?? String(value));
  if (/^(FLOAT4|REAL)$/.test(typeName)) return Number(numberText ?? value);
  if (/^(FLOAT8|DOUBLE PRECISION)$/.test(typeName)) return Number(numberText ?? value);
  if (/^(NUMERIC|DECIMAL|DEC)$/.test(typeName)) {
    const exact = numberText ?? (typeof value === 'string' ? value : stringifyConnectJson(value));
    return decimalToPlainString(exact);
  }
  if (/^(BYTEA|BYTES|BLOB)$/.test(typeName)) {
    if (typeof value !== 'string') throw new ConnectDataError(`CockroachDB ${column.name} byte value must be a string`);
    return value.startsWith('\\x') ? Buffer.from(value.slice(2), 'hex') : Buffer.from(value, 'base64');
  }
  if (typeName === 'DATE') return dateDays(String(value));
  if (/^(TIME|TIME WITHOUT TIME ZONE)$/.test(typeName)) return timeMicros(String(value));
  if (/^(TIMESTAMP|TIMESTAMP WITHOUT TIME ZONE)$/.test(typeName)) {
    const parsed = parseCockroachTimestamp(String(value));
    if (parsed === null) return null;
    return eventTimestampValues(parsed).microseconds;
  }
  if (/^(TIMESTAMPTZ|TIMESTAMP WITH TIME ZONE)$/.test(typeName)) return normalizeZonedTemporal(String(value));
  if (/^(TIMETZ|TIME WITH TIME ZONE)$/.test(typeName)) return normalizeZonedTemporal(String(value));
  if (typeName === 'JSON' || typeName === 'JSONB' || typeName.endsWith('[]')) {
    return typeof value === 'string' ? value : stringifyConnectJson(value);
  }
  if (schema.type === 'string') return value instanceof JsonNumber ? value.value : String(value);
  return value;
}

function schemaForColumn(column: CockroachColumnDefinition): Schema {
  const type = (column.userDefinedTypeName ?? column.typeName).toUpperCase();
  let builder: SchemaBuilder;
  if (/^(BOOL|BOOLEAN)$/.test(type)) builder = SchemaBuilder.bool();
  else if (/^(INT2|SMALLINT|SMALLSERIAL)$/.test(type)) builder = SchemaBuilder.int16();
  else if (/^(INT4|INT|INTEGER|SERIAL)$/.test(type)) builder = SchemaBuilder.int32();
  else if (/^(INT8|BIGINT|BIGSERIAL)$/.test(type)) builder = SchemaBuilder.int64();
  else if (/^(FLOAT4|REAL)$/.test(type)) builder = SchemaBuilder.float32();
  else if (/^(FLOAT8|DOUBLE PRECISION)$/.test(type)) builder = SchemaBuilder.float64();
  else if (/^(NUMERIC|DECIMAL|DEC)$/.test(type)) builder = SchemaBuilder.string();
  else if (/^(BYTEA|BYTES|BLOB)$/.test(type)) builder = SchemaBuilder.bytes();
  else if (type === 'DATE') builder = SchemaBuilder.int32().name('io.debezium.time.Date');
  else if (/^(TIME|TIME WITHOUT TIME ZONE)$/.test(type)) builder = SchemaBuilder.int64().name('io.debezium.time.MicroTime');
  else if (/^(TIMESTAMP|TIMESTAMP WITHOUT TIME ZONE)$/.test(type)) builder = SchemaBuilder.int64().name('io.debezium.time.MicroTimestamp');
  else if (/^(TIMETZ|TIME WITH TIME ZONE)$/.test(type)) builder = SchemaBuilder.string().name('io.debezium.time.ZonedTime');
  else if (/^(TIMESTAMPTZ|TIMESTAMP WITH TIME ZONE)$/.test(type)) builder = SchemaBuilder.string().name('io.debezium.time.ZonedTimestamp');
  else builder = SchemaBuilder.string();
  builder.optional();
  return builder.build();
}

function operationCode(value: unknown, after: unknown, before: unknown): OperationCode {
  if (typeof value === 'string') {
    const op = value.toLowerCase();
    if (op === 'r' || op === 'c' || op === 'u' || op === 'd' || op === 't' || op === 'm') return op;
  }
  if (after === null) return 'd';
  if (isRecord(before)) return 'u';
  return 'c';
}

function parseKey(value: string | Uint8Array | null, primaryKey: readonly string[]): Readonly<Record<string, unknown>> | null {
  if (value === null || primaryKey.length === 0) return null;
  const parsed = parseConnectJson(typeof value === 'string' ? Buffer.from(value, 'utf8') : value);
  const key = isRecord(parsed) && Object.hasOwn(parsed, 'payload') ? parsed.payload : parsed;
  if (isRecord(key)) return key;
  if (Array.isArray(key) && key.length === primaryKey.length) {
    return Object.freeze(Object.fromEntries(primaryKey.map((name, index) => [name, key[index]])));
  }
  if (primaryKey.length === 1) return { [primaryKey[0]!]: key };
  throw new ConnectDataError('CockroachDB changefeed key must be a JSON object for a composite primary key');
}

function payloadOf(value: CockroachChangefeedValue): CockroachChangefeedValue {
  return isRecord(value.payload) ? value.payload : value;
}

function toInteger(value: unknown, bits: 16 | 32): number {
  const parsed = BigInt(value instanceof JsonNumber ? value.value : String(value));
  const minimum = -(1n << BigInt(bits - 1));
  const maximum = (1n << BigInt(bits - 1)) - 1n;
  if (parsed < minimum || parsed > maximum) throw new ConnectDataError(`CockroachDB integer value exceeds int${bits}`);
  return Number(parsed);
}

function decimalToPlainString(value: string): string {
  const match = /^([+-]?)(\d+)(?:\.(\d+))?(?:[eE]([+-]?\d+))?$/.exec(value);
  if (match === null) throw new ConnectDataError(`Invalid CockroachDB decimal value ${value}`);
  const sign = match[1] === '-' ? '-' : '';
  const integer = match[2]!;
  const fraction = match[3] ?? '';
  const digits = `${integer}${fraction}`;
  const decimalIndex = integer.length + Number(match[4] ?? '0');
  if (decimalIndex <= 0) return `${sign}0.${'0'.repeat(-decimalIndex)}${digits}`;
  if (decimalIndex >= digits.length) return `${sign}${digits}${'0'.repeat(decimalIndex - digits.length)}`;
  return `${sign}${digits.slice(0, decimalIndex)}.${digits.slice(decimalIndex)}`;
}

function dateDays(value: string): number {
  const time = Date.parse(`${value}T00:00:00.000Z`);
  if (!Number.isFinite(time) || time % 86_400_000 !== 0) throw new ConnectDataError(`Invalid CockroachDB date ${value}`);
  return time / 86_400_000;
}

function timeMicros(value: string): bigint {
  const match = /^(\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?(?:[+-].*)?$/.exec(value);
  if (match === null) throw new ConnectDataError(`Invalid CockroachDB time ${value}`);
  const fraction = Number(((match[4] ?? '') + '000000').slice(0, 6));
  return BigInt(Number(match[1]) * 3_600_000_000 + Number(match[2]) * 60_000_000 + Number(match[3]) * 1_000_000 + fraction);
}

function normalizeZonedTemporal(value: string): string {
  const normalized = value.trim().replace(' ', 'T');
  if (/Z$/i.test(normalized) || /[+-]\d{2}:\d{2}$/.test(normalized)) return normalized;
  if (/[+-]\d{4}$/.test(normalized)) return normalized.replace(/([+-]\d{2})(\d{2})$/, '$1:$2');
  if (/[+-]\d{2}$/.test(normalized)) return normalized.replace(/([+-]\d{2})$/, '$1:00');
  return `${normalized}Z`;
}

function optionalStringSchema(): Schema {
  return Schema.primitive('string', { optional: true });
}

function optionalTransactionSchema(): Schema {
  return Schema.struct([
    { name: 'id', schema: optionalStringSchema() },
    { name: 'total_order', schema: Schema.primitive('int64', { optional: true }) },
    { name: 'data_collection_order', schema: Schema.primitive('int64', { optional: true }) },
  ], { name: 'io.debezium.connector.transaction', optional: true });
}

function schemaName(value: string): string {
  return value.replace(/[^A-Za-z0-9_.-]/g, '_');
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value) && !(value instanceof Uint8Array);
}
