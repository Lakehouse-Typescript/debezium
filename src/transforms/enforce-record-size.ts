/// <reference lib="esnext.disposable" preserve="true" />
import { createHash } from 'node:crypto';
import { Buffer } from 'node:buffer';
import { ConnectDataError, Schema, Struct } from '../connect/data.js';
import { SourceRecord, type ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';
import { stringifyJson } from '../core/sink.js';

export interface OversizedRecord {
  readonly key: string;
  readonly payload: Uint8Array;
  readonly contentType: 'application/json';
}

export interface OversizedRecordReference {
  readonly storage: string;
  readonly uri: string | URL;
  readonly sizeBytes: number;
}

/** Storage contract for durable claim-check references. Async providers run through applyAsync. */
export type OversizedRecordStorage = (
  | {
      write(record: OversizedRecord): OversizedRecordReference;
      writeAsync?: (record: OversizedRecord) => Promise<OversizedRecordReference>;
    }
  | {
      writeAsync(record: OversizedRecord): Promise<OversizedRecordReference>;
      write?: (record: OversizedRecord) => OversizedRecordReference;
    }
) & { close(): void };

interface TruncatableField {
  readonly name: string;
  readonly value: string | Uint8Array;
  readonly size: number;
}

interface ClaimCheckField {
  readonly section: 'before' | 'after';
  readonly name: string;
  readonly schema: Schema;
}

type RecordSizeStrategy = 'truncate' | 'claim_check';

const EMPTY_STRUCT_SIZE = 56;
const EMPTY_STRING_SIZE = 56;
const EMPTY_BYTES_SIZE = 24;
const EMPTY_ARRAY_SIZE = 64;
const EMPTY_MAP_SIZE = 88;
const EMPTY_PRIMITIVE_SIZE = 24;
const REFERENCE_SIZE = 8;
const STORAGE_CONFIG_PREFIX = 'claim.check.storage.';

/** Reduces oversized source records with proportional truncation or a durable claim check. */
export class EnforceRecordSize<R extends ConnectRecord<R>> implements Transformation<R> {
  private maxBytes = 0;
  private compressionRatio = 1;
  private minFieldSize = 25_000;
  private strategy: RecordSizeStrategy = 'truncate';
  private claimCheckColumns: readonly RegExp[] = Object.freeze([]);
  private storage: OversizedRecordStorage | null;
  private closed = false;

  constructor(
    config: Readonly<Record<string, unknown>> = {},
    storage: OversizedRecordStorage | null = null,
  ) {
    this.storage = storage;
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    this.maxBytes = readPositiveInteger(config['max.bytes'], 'max.bytes');
    this.compressionRatio = readPositiveNumber(config['compression.ratio'], 1, 'compression.ratio');
    this.minFieldSize = readNonNegativeInteger(config['min.field.size'], 25_000, 'min.field.size');
    const strategy = readString(config['strategy'], 'truncate', 'strategy').toLowerCase();
    if (strategy !== 'truncate' && strategy !== 'claim_check') {
      throw new ConnectDataError('strategy must be truncate or claim_check');
    }
    this.strategy = strategy;
    this.claimCheckColumns = parseSelectors(config['claim.check.columns.include.list']);
    if (strategy === 'claim_check') {
      if (this.storage === null) throw new ConnectDataError('claim.check.storage.class must resolve to a registered storage provider when strategy is claim_check');
      if (this.claimCheckColumns.length === 0) {
        throw new ConnectDataError('claim.check.columns.include.list must contain at least one pattern when strategy is claim_check');
      }
    }
  }

  apply(record: R): R | null {
    if (!(record instanceof SourceRecord) || !(record.value instanceof Struct)) return record;
    const rawEstimate = approximateRecordSize(record);
    const currentSize = Math.ceil(rawEstimate * this.compressionRatio);
    if (currentSize <= this.maxBytes) return record;
    if (this.strategy === 'claim_check') return this.applyClaimCheck(record);

    const envelope = record.value;
    const beforeFields = getTruncatableFields(envelope, 'before', this.minFieldSize);
    const afterFields = getTruncatableFields(envelope, 'after', this.minFieldSize);
    const beforeBytes = beforeFields.reduce((total, field) => total + field.size, 0);
    const afterBytes = afterFields.reduce((total, field) => total + field.size, 0);
    const totalBytes = beforeBytes + afterBytes;
    if (totalBytes <= 0) return record;

    const excess = currentSize - this.maxBytes;
    const beforeExcess = Math.ceil(beforeBytes / totalBytes * excess);
    const afterExcess = Math.ceil(afterBytes / totalBytes * excess);
    truncateFields(envelope, 'before', beforeFields, beforeBytes, beforeExcess);
    truncateFields(envelope, 'after', afterFields, afterBytes, afterExcess);
    return record.newRecord(
      record.topic,
      record.kafkaPartition,
      record.keySchema,
      record.key,
      record.valueSchema,
      envelope,
      record.timestamp,
      record.headers,
    );
  }

  async applyAsync(record: R): Promise<R | null> {
    if (this.strategy !== 'claim_check' || !(record instanceof SourceRecord) || !(record.value instanceof Struct)) {
      return this.apply(record);
    }
    const currentSize = Math.ceil(approximateRecordSize(record) * this.compressionRatio);
    if (currentSize <= this.maxBytes) return record;
    return this.applyClaimCheckAsync(record);
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    this.storage?.close();
    this.storage = null;
  }

  [Symbol.dispose](): void {
    this.close();
  }

  private applyClaimCheck(record: SourceRecord): R {
    const prepared = this.prepareClaimCheck(record);
    if (prepared === null) return record as unknown as R;
    const storage = this.storage!;
    if (storage.write === undefined) {
      throw new ConnectDataError('Asynchronous claim-check storage requires TransformationChain.applyAsync');
    }
    const reference = storage.write({
      key: prepared.serialized.key,
      payload: prepared.serialized.payload,
      contentType: 'application/json',
    });
    return this.createClaimCheckRecord(record, prepared.fields, prepared.serialized, reference);
  }

  private async applyClaimCheckAsync(record: SourceRecord): Promise<R> {
    const prepared = this.prepareClaimCheck(record);
    if (prepared === null) return record as unknown as R;
    const claimCheck = {
      key: prepared.serialized.key,
      payload: prepared.serialized.payload,
      contentType: 'application/json' as const,
    };
    const storage = this.storage!;
    const reference = storage.writeAsync === undefined
      ? storage.write!(claimCheck)
      : await storage.writeAsync(claimCheck);
    return this.createClaimCheckRecord(record, prepared.fields, prepared.serialized, reference);
  }

  private prepareClaimCheck(record: SourceRecord): Readonly<{
    fields: readonly ClaimCheckField[];
    serialized: ReturnType<typeof serializeRecord>;
  }> | null {
    const envelope = record.value as Struct;
    const fields = findClaimCheckFields(envelope, record.topic ?? '', this.claimCheckColumns);
    if (!hasClaimCheckColumns(envelope, record.topic ?? '', this.claimCheckColumns)) return null;
    if (fields.length === 0) {
      throw new ConnectDataError(`Claim-check columns are present but null in record for topic ${record.topic ?? ''}`);
    }
    return { fields, serialized: serializeRecord(record) };
  }

  private createClaimCheckRecord(
    record: SourceRecord,
    fields: readonly ClaimCheckField[],
    serialized: ReturnType<typeof serializeRecord>,
    reference: OversizedRecordReference,
  ): R {
    validateReference(reference);

    const envelope = record.value as Struct;
    const replacement = copyStruct(envelope);
    for (const field of fields) {
      const section = replacement.get<unknown>(field.section);
      if (!(section instanceof Struct)) continue;
      const marker = stringifyJson({
        __debezium_claim_check: true,
        version: 1,
        storage: reference.storage,
        uri: reference.uri instanceof URL ? reference.uri.toString() : reference.uri,
        column: field.name,
        size_bytes: reference.sizeBytes,
        sha256: serialized.sha256,
      });
      section.put(field.name, field.schema.type === 'bytes' ? Buffer.from(marker, 'utf8') : marker);
    }

    const transformed = record.newRecord(
      record.topic,
      record.kafkaPartition,
      record.keySchema,
      record.key,
      record.valueSchema,
      replacement,
      record.timestamp,
      record.headers,
    );
    const replacementSize = Math.ceil(approximateRecordSize(transformed) * this.compressionRatio);
    if (replacementSize > this.maxBytes) {
      throw new ConnectDataError(`Claim-check replacement for topic ${record.topic ?? ''} still exceeds max.bytes: ${replacementSize} > ${this.maxBytes}`);
    }
    return transformed as unknown as R;
  }
}

export function createEnforceRecordSizeTransformation<R extends ConnectRecord<R>>(
  config: Readonly<Record<string, unknown>>,
  createStorage: (className: string, config: Readonly<Record<string, string>>) => OversizedRecordStorage,
): EnforceRecordSize<R> {
  const strategy = readString(config['strategy'], 'truncate', 'strategy').toLowerCase();
  if (strategy !== 'claim_check') return new EnforceRecordSize<R>(config);
  const className = readString(config['claim.check.storage.class'], '', 'claim.check.storage.class');
  if (className.length === 0) throw new ConnectDataError('claim.check.storage.class is required for claim_check');
  const storageConfig: Record<string, string> = {};
  for (const [name, value] of Object.entries(config)) {
    if (!name.startsWith(STORAGE_CONFIG_PREFIX) || name === 'claim.check.storage.class') continue;
    if (typeof value !== 'string') throw new ConnectDataError(`${name} must be a string`);
    storageConfig[name.slice(STORAGE_CONFIG_PREFIX.length)] = value;
  }
  const storage = createStorage(className, Object.freeze(storageConfig));
  try {
    return new EnforceRecordSize<R>(config, storage);
  } catch (error) {
    storage.close();
    throw error;
  }
}

function getTruncatableFields(envelope: Struct, sectionName: 'before' | 'after', minFieldSize: number): TruncatableField[] {
  if (envelope.schema.field(sectionName) === undefined) return [];
  const section = envelope.get<unknown>(sectionName);
  if (!(section instanceof Struct)) return [];
  const result: TruncatableField[] = [];
  for (const field of section.schema.fields) {
    const value = section.get<unknown>(field.name);
    if (typeof value === 'string' && value.length > minFieldSize) result.push({ name: field.name, value, size: value.length });
    else if (value instanceof Uint8Array && value.length > minFieldSize) result.push({ name: field.name, value, size: value.length });
  }
  return result;
}

function truncateFields(
  envelope: Struct,
  sectionName: 'before' | 'after',
  fields: readonly TruncatableField[],
  totalBytes: number,
  excess: number,
): void {
  if (fields.length === 0 || totalBytes === 0 || excess <= 0) return;
  const section = envelope.get<unknown>(sectionName);
  if (!(section instanceof Struct)) return;
  for (const field of fields) {
    const bytesToRemove = Math.ceil(field.size / totalBytes * excess);
    const newSize = Math.max(0, field.size - bytesToRemove);
    if (typeof field.value === 'string') {
      if (field.value.length > newSize) section.put(field.name, field.value.slice(0, newSize));
    } else if (field.value.length > newSize) {
      section.put(field.name, field.value.slice(0, newSize));
    }
  }
}

function findClaimCheckFields(envelope: Struct, topic: string, selectors: readonly RegExp[]): ClaimCheckField[] {
  const result: ClaimCheckField[] = [];
  for (const sectionName of ['before', 'after'] as const) {
    if (envelope.schema.field(sectionName) === undefined) continue;
    const section = envelope.get<unknown>(sectionName);
    if (!(section instanceof Struct)) continue;
    for (const field of section.schema.fields) {
      if (!matchesSelector(selectors, topic, field.name)) continue;
      const supported = field.schema.type === 'string' || (field.schema.type === 'bytes' && field.schema.name === undefined);
      if (!supported) throw new ConnectDataError(`Claim-check column ${field.name} has unsupported schema ${field.schema.type}; supported schemas are STRING and unnamed BYTES`);
      if (section.get(field.name) !== null) result.push({ section: sectionName, name: field.name, schema: field.schema });
    }
  }
  return result;
}

function hasClaimCheckColumns(envelope: Struct, topic: string, selectors: readonly RegExp[]): boolean {
  for (const sectionName of ['before', 'after'] as const) {
    const sectionSchema = envelope.schema.field(sectionName)?.schema;
    if (sectionSchema?.type !== 'struct') continue;
    if (sectionSchema.fields.some((field) => matchesSelector(selectors, topic, field.name))) return true;
  }
  return false;
}

function matchesSelector(selectors: readonly RegExp[], topic: string, name: string): boolean {
  return selectors.some((selector) => {
    selector.lastIndex = 0;
    if (selector.test(name)) return true;
    selector.lastIndex = 0;
    return selector.test(`${topic}.${name}`);
  });
}

function parseSelectors(value: unknown): readonly RegExp[] {
  if (value === undefined || value === null || value === '') return Object.freeze([]);
  const candidates = typeof value === 'string'
    ? value.split(',').map((item) => item.trim()).filter(Boolean)
    : Array.isArray(value) && value.every((item) => typeof item === 'string') ? value as string[] : null;
  if (candidates === null) throw new ConnectDataError('claim.check.columns.include.list must be a comma-separated list');
  try {
    return Object.freeze(candidates.map((candidate) => new RegExp(candidate, 'i')));
  } catch (error) {
    throw new ConnectDataError('claim.check.columns.include.list contains an invalid regular expression', { cause: error });
  }
}

function serializeRecord(record: SourceRecord): { readonly key: string; readonly payload: Buffer; readonly sha256: string } {
  const payloadObject = {
    version: 1,
    topic: record.topic,
    sourcePartition: canonicalMap(record.sourcePartition),
    sourceOffset: canonicalMap(record.sourceOffset),
    headers: record.headers.map((header) => ({ key: header.key, value: connectValue(header.schema, header.value) })),
    key: connectValue(record.keySchema, record.key),
    value: connectValue(record.valueSchema, record.value),
  };
  const payload = Buffer.from(stringifyJson(payloadObject), 'utf8');
  const sha256 = createHash('sha256').update(payload).digest('hex');
  const positionHash = createHash('sha256').update(stringifyJson({
    sourcePartition: canonicalMap(record.sourcePartition),
    sourceOffset: canonicalMap(record.sourceOffset),
  })).digest('hex');
  const topic = (record.topic ?? 'unknown-topic').replace(/[^A-Za-z0-9_.=-]/g, '_');
  return { key: `${topic}/offset-${positionHash.slice(0, 16)}-sha256-${sha256}.json`, payload, sha256 };
}

function canonicalMap(value: Readonly<Record<string, unknown>>): Record<string, unknown> {
  const result: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
  for (const key of Object.keys(value).sort()) result[key] = canonicalValue(value[key]);
  return result;
}

function canonicalValue(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(canonicalValue);
  if (value instanceof Map) {
    const result: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
    for (const [key, member] of [...value.entries()].sort(([left], [right]) => String(left).localeCompare(String(right)))) {
      result[String(key)] = canonicalValue(member);
    }
    return result;
  }
  if (value instanceof Uint8Array) return Buffer.from(value).toString('base64');
  if (typeof value === 'object' && value !== null && !(value instanceof Date) && !(value instanceof Struct)) {
    const result: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
    for (const key of Object.keys(value).sort()) result[key] = canonicalValue((value as Record<string, unknown>)[key]);
    return result;
  }
  if (value instanceof Date) return value.toISOString();
  if (value instanceof Struct) return connectValue(value.schema, value);
  return value;
}

function connectValue(schema: Schema | null | undefined, value: unknown): unknown {
  if (value === null || value === undefined) return null;
  if (schema?.type === 'struct' && value instanceof Struct) {
    const result: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
    for (const field of schema.fields) result[field.name] = connectValue(field.schema, value.get(field.name));
    return result;
  }
  if (schema?.type === 'array' && Array.isArray(value)) return value.map((member) => connectValue(schema.valueSchema, member));
  if (schema?.type === 'map') {
    const entries = value instanceof Map ? [...value.entries()] : Object.entries(value as Record<string, unknown>);
    const result: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
    for (const [key, member] of entries) result[String(key)] = connectValue(schema.valueSchema, member);
    return result;
  }
  if (schema?.type === 'bytes' && value instanceof Uint8Array) return Buffer.from(value).toString('base64');
  if (value instanceof Struct) return canonicalValue(value);
  return canonicalValue(value);
}

function approximateRecordSize(record: SourceRecord): number {
  return Object.keys(record.sourcePartition).length * 100 + Object.keys(record.sourceOffset).length * 100 +
    record.headers.length * 100 + 8 + approximateValueSize(record.keySchema, record.key) +
    approximateValueSize(record.valueSchema, record.value) + Buffer.byteLength(record.topic ?? '', 'utf8');
}

function approximateValueSize(schema: Schema | null, value: unknown): number {
  if (schema === null) return approximatePlainValueSize(value);
  switch (schema.type) {
    case 'boolean':
    case 'int8':
    case 'int16':
    case 'int32':
    case 'int64':
    case 'float32':
    case 'float64': return EMPTY_PRIMITIVE_SIZE;
    case 'string': return value === null ? 0 : EMPTY_STRING_SIZE + (value as string).length;
    case 'bytes': return value === null ? 0 : EMPTY_BYTES_SIZE + byteLength(value);
    case 'struct': {
      if (!(value instanceof Struct)) return 0;
      return EMPTY_STRUCT_SIZE + schema.fields.reduce((size, field) =>
        size + REFERENCE_SIZE + approximateValueSize(field.schema, value.get(field.name)), 0);
    }
    case 'array':
      if (!Array.isArray(value)) return 0;
      return EMPTY_ARRAY_SIZE + value.reduce<number>((size, member) =>
        size + REFERENCE_SIZE + approximateValueSize(schema.valueSchema!, member), 0);
    case 'map': {
      const entries = value instanceof Map ? [...value.entries()] : isRecord(value) ? Object.entries(value) : [];
      return EMPTY_MAP_SIZE + entries.reduce((size, [key, member]) => size + REFERENCE_SIZE * 2 +
        approximateValueSize(schema.keySchema!, key) + approximateValueSize(schema.valueSchema!, member), 0);
    }
  }
}

function approximatePlainValueSize(value: unknown): number {
  if (value === null || value === undefined) return 0;
  if (typeof value === 'string') return EMPTY_STRING_SIZE + value.length;
  if (value instanceof Uint8Array) return EMPTY_BYTES_SIZE + value.length;
  if (value instanceof Struct) return approximateValueSize(value.schema, value);
  if (Array.isArray(value)) return EMPTY_ARRAY_SIZE + value.reduce((size, member) => size + REFERENCE_SIZE + approximatePlainValueSize(member), 0);
  if (value instanceof Map) return EMPTY_MAP_SIZE + [...value.entries()].reduce((size, [key, member]) => size + 2 * REFERENCE_SIZE + approximatePlainValueSize(key) + approximatePlainValueSize(member), 0);
  if (isRecord(value)) return EMPTY_STRUCT_SIZE + Object.values(value).reduce<number>((size, member) => size + REFERENCE_SIZE + approximatePlainValueSize(member), 0);
  return EMPTY_PRIMITIVE_SIZE;
}

function byteLength(value: unknown): number {
  if (value instanceof Uint8Array) return value.length;
  throw new ConnectDataError('BYTES values must be Uint8Array instances');
}

function copyStruct(value: Struct): Struct {
  const copy = new Struct(value.schema);
  for (const field of value.schema.fields) {
    if (!value.has(field.name)) continue;
    const member = value.get<unknown>(field.name);
    copy.put(field.name, member instanceof Struct ? copyStruct(member) : member);
  }
  return copy;
}

function validateReference(value: OversizedRecordReference): void {
  if (typeof value !== 'object' || value === null || typeof value.storage !== 'string' || value.storage.length === 0 ||
    !(typeof value.uri === 'string' || value.uri instanceof URL) || !Number.isSafeInteger(value.sizeBytes) || value.sizeBytes < 0) {
    throw new ConnectDataError('Claim-check storage returned an invalid record reference');
  }
}

function readString(value: unknown, fallback: string, name: string): string {
  if (value === undefined || value === null) return fallback;
  if (typeof value !== 'string') throw new ConnectDataError(`${name} must be a string`);
  return value;
}

function readPositiveInteger(value: unknown, name: string): number {
  if (typeof value !== 'number' && typeof value !== 'string') throw new ConnectDataError(`${name} is required and must be a positive integer`);
  const number = Number(value);
  if (!Number.isSafeInteger(number) || number < 1) throw new ConnectDataError(`${name} must be a positive integer`);
  return number;
}

function readNonNegativeInteger(value: unknown, fallback: number, name: string): number {
  const number = value === undefined ? fallback : typeof value === 'number' || typeof value === 'string' ? Number(value) : NaN;
  if (!Number.isSafeInteger(number) || number < 0) throw new ConnectDataError(`${name} must be a non-negative integer`);
  return number;
}

function readPositiveNumber(value: unknown, fallback: number, name: string): number {
  const number = value === undefined ? fallback : typeof value === 'number' || typeof value === 'string' ? Number(value) : NaN;
  if (!Number.isFinite(number) || number <= 0) throw new ConnectDataError(`${name} must be a positive number`);
  return number;
}

function isRecord(value: unknown): value is Readonly<Record<string, unknown>> {
  return typeof value === 'object' && value !== null && !Array.isArray(value) && !(value instanceof Uint8Array) && !(value instanceof Date);
}
