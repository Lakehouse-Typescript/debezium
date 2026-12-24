import { ConnectDataError, Schema, Struct } from '../connect/data.js';
import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';
import { unscaledDecimal } from '../jdbc/values.js';
import { Envelope, EnvelopeFieldName, Operation } from '../connect/envelope.js';

type HashFunction = 'java' | 'murmur';

interface ResolvedPartitionField {
  readonly schema: Schema;
  readonly value: unknown;
}

const MURMUR_C1 = 0x87c37b91114253d5n;
const MURMUR_C2 = 0x4cf5ad432745937fn;

export class PartitionRouting<R extends ConnectRecord<R>> implements Transformation<R> {
  private payloadFields: readonly string[] = Object.freeze([]);
  private partitionCount = 1;
  private hashFunction: HashFunction = 'java';

  constructor(config: Readonly<Record<string, unknown>> = {}) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    const fields = readStringList(config['partition.payload.fields']);
    if (fields.length === 0 || fields.some((field) => field.length === 0)) {
      throw new ConnectDataError('partition.payload.fields must contain at least one field path');
    }
    const countValue = config['partition.topic.num'];
    const count = typeof countValue === 'string' ? Number(countValue) : countValue;
    if (typeof count !== 'number' || !Number.isSafeInteger(count) || count < 1) {
      throw new ConnectDataError('partition.topic.num must be a positive integer');
    }
    const hashValue = config['partition.hash.function'];
    if (hashValue !== undefined && typeof hashValue !== 'string') {
      throw new ConnectDataError('partition.hash.function must be a string');
    }
    const normalizedHash = typeof hashValue === 'string' ? hashValue.trim().toLowerCase() : 'java';
    this.hashFunction = normalizedHash === 'murmur' ? 'murmur' : 'java';
    this.payloadFields = Object.freeze(fields);
    this.partitionCount = count;
  }

  apply(record: R): R {
    const isEnvelope = record.value !== null &&
      Envelope.isEnvelopeSchema(record.valueSchema ?? (record.value instanceof Struct ? record.value.schema : null));
    if (record.value !== null && !isEnvelope) return record;
    if (isEnvelope && !(record.value instanceof Struct)) {
      throw new ConnectDataError('PartitionRouting requires a struct Debezium envelope');
    }

    const envelope = record.value instanceof Struct ? record.value : null;
    const key = record.key instanceof Struct ? record.key : null;
    if (envelope !== null) {
      const operation = envelope.schema.field(EnvelopeFieldName.OPERATION) === undefined
        ? null
        : envelope.get<unknown>(EnvelopeFieldName.OPERATION);
      if (operation === Operation.TRUNCATE || operation === Operation.MESSAGE) return record;
    }

    const values = this.payloadFields.flatMap((path) => {
      const value = resolveField(path, key, envelope);
      return value === null ? [] : [value];
    });
    if (values.length === 0) return record;

    let totalHash = 0;
    for (const value of values) {
      const hash = this.hashFunction === 'murmur'
        ? murmurHash(value.value, value.schema)
        : javaHash(value.value, value.schema);
      totalHash = (totalHash + hash) | 0;
    }
    let normalizedHash = totalHash & 0x7fffffff;
    if (normalizedHash === 0x7fffffff) normalizedHash = 0;
    const partition = normalizedHash % this.partitionCount;
    return record.newRecord(
      record.topic,
      partition,
      record.keySchema,
      record.key,
      record.valueSchema,
      record.value,
      record.timestamp,
      record.headers,
    );
  }

  close(): void {}
}

function resolveField(
  path: string,
  key: Struct | null,
  envelope: Struct | null,
): ResolvedPartitionField | null {
  const segments = path.split('.').map((segment) => segment.trim());
  if (segments.some((segment) => segment.length === 0)) return null;
  let current: Struct | null;
  if (segments.length > 1 && segments[0] === 'key') {
    current = key;
    segments.shift();
  } else {
    current = envelope;
  }
  if (current === null) return null;

  let result: ResolvedPartitionField | null = null;
  for (let index = 0; index < segments.length; index++) {
    let name = segments[index]!;
    if (name === 'change' && segments.length > 1 && envelope !== null) {
      const operationField = envelope.schema.field(EnvelopeFieldName.OPERATION);
      const operation = operationField === undefined ? null : envelope.get<unknown>(EnvelopeFieldName.OPERATION);
      name = operation === Operation.DELETE ? EnvelopeFieldName.BEFORE : EnvelopeFieldName.AFTER;
    }
    const field = current.schema.field(name);
    if (field === undefined) return null;
    const stored: unknown = current.get<unknown>(name);
    const value: unknown = stored === null && field.schema.hasDefaultValue ? field.schema.defaultValue : stored;
    result = { schema: field.schema, value };
    if (index < segments.length - 1) {
      if (!(value instanceof Struct)) return null;
      current = value;
    }
  }
  return result?.value === null || result === null ? null : result;
}

function javaHash(value: unknown, schema: Schema): number {
  // Java holds these logical types as BigDecimal and java.util.Date.
  if (schema.name === 'org.apache.kafka.connect.data.Decimal' && value instanceof Uint8Array) {
    return (31 * bigIntegerHash(unscaledDecimal(value)) + Number(schema.parameters['scale'] ?? 0)) | 0;
  }
  if (schema.name === 'org.apache.kafka.connect.data.Date') return javaLongHash(BigInt(Number(value)) * 86_400_000n);
  if (typeof value === 'string') return javaStringHash(value);
  if (typeof value === 'boolean') return value ? 1231 : 1237;
  if (schema.type === 'int64' || typeof value === 'bigint') return javaLongHash(toBigInt(value));
  if (schema.type === 'int8' || schema.type === 'int16' || schema.type === 'int32') {
    return toInt32(Number(value));
  }
  if (schema.type === 'float32') return float32Hash(Number(value));
  if (schema.type === 'float64') return float64Hash(Number(value));
  if (value instanceof Uint8Array) return byteBufferHash(value);
  if (Array.isArray(value)) {
    let result = 1;
    for (const member of value) result = (31 * result + (member === null ? 0 : javaHash(member, schema.valueSchema ?? Schema.STRING_SCHEMA))) | 0;
    return result;
  }
  if (value instanceof Struct) {
    let result = 0;
    for (const field of value.schema.fields) {
      const member = value.get<unknown>(field.name);
      result = (31 * result + (member === null ? 0 : javaHash(member, field.schema))) | 0;
    }
    return result;
  }
  if (value instanceof Map) {
    let result = 0;
    for (const [key, member] of value) {
      const keyHash = javaHash(key, schema.keySchema ?? Schema.STRING_SCHEMA);
      const memberHash = member === null ? 0 : javaHash(member, schema.valueSchema ?? Schema.STRING_SCHEMA);
      result = (result + (keyHash ^ memberHash)) | 0;
    }
    return result;
  }
  if (typeof value === 'number') return toInt32(value);
  return 0;
}

function murmurHash(value: unknown, schema: Schema): number {
  if (typeof value === 'string') return murmurHashBytes(javaUtf8(value));
  return murmurHashInt(javaHash(value, schema));
}

function murmurHashInt(value: number): number {
  const bytes = new Uint8Array(4);
  new DataView(bytes.buffer).setInt32(0, value | 0, true);
  return murmurHashBytes(bytes, true);
}

function murmurHashBytes(bytes: Uint8Array, signedTail = false): number {
  const seed = 9001n;
  const state = {
    h1: 0x9368e53c2f6af274n ^ seed,
    h2: 0x586dcd208f7cd3fdn ^ seed,
    c1: MURMUR_C1,
    c2: MURMUR_C2,
  };
  let offset = 0;
  while (offset + 16 <= bytes.length) {
    bmix(state, readUint64(bytes, offset), readUint64(bytes, offset + 8));
    offset += 16;
  }
  const remaining = bytes.length - offset;
  let k1 = 0n;
  let k2 = 0n;
  for (let index = 0; index < remaining; index++) {
    const rawByte = bytes[offset + index]!;
    const byte = BigInt(signedTail && rawByte > 127 ? rawByte - 256 : rawByte);
    if (index < 8) k1 = asUint64(k1 ^ (byte << BigInt(index * 8)));
    else k2 = asUint64(k2 ^ (byte << BigInt((index - 8) * 8)));
  }
  if (remaining > 0) bmix(state, k1, k2);
  state.h2 ^= BigInt(bytes.length);
  state.h1 = asUint64(state.h1 + state.h2);
  state.h2 = asUint64(state.h2 + state.h1);
  state.h1 = fmix(state.h1);
  state.h2 = fmix(state.h2);
  state.h1 = asUint64(state.h1 + state.h2);
  return Number(BigInt.asIntN(32, (state.h1 >> 32n) & 0xffff_ffffn));
}

function bmix(
  state: { h1: bigint; h2: bigint; c1: bigint; c2: bigint },
  inputK1: bigint,
  inputK2: bigint,
): void {
  let k1 = asUint64(inputK1 * state.c1);
  k1 = asUint64(rotateLeft(k1, 23) * state.c2);
  state.h1 = asUint64((state.h1 ^ k1) + state.h2);
  state.h2 = rotateLeft(state.h2, 41);
  let k2 = asUint64(inputK2 * state.c2);
  k2 = asUint64(rotateLeft(k2, 23) * state.c1);
  state.h2 = asUint64((state.h2 ^ k2) + state.h1);
  state.h1 = asUint64(state.h1 * 3n + 0x52dce729n);
  state.h2 = asUint64(state.h2 * 3n + 0x38495ab5n);
  state.c1 = asUint64(state.c1 * 5n + 0x7b7d159cn);
  state.c2 = asUint64(state.c2 * 5n + 0x6bce6396n);
}

function fmix(value: bigint): bigint {
  let mixed = value;
  mixed ^= mixed >> 33n;
  mixed = asUint64(mixed * 0xff51afd7ed558ccdn);
  mixed ^= mixed >> 33n;
  mixed = asUint64(mixed * 0xc4ceb9fe1a85ec53n);
  mixed ^= mixed >> 33n;
  return asUint64(mixed);
}

function readUint64(bytes: Uint8Array, offset: number): bigint {
  let value = 0n;
  for (let index = 0; index < 8; index++) value |= BigInt(bytes[offset + index]!) << BigInt(index * 8);
  return value;
}

function rotateLeft(value: bigint, bits: bigint | number): bigint {
  const shift = typeof bits === 'number' ? BigInt(bits) : bits;
  return asUint64((value << shift) | (value >> (64n - shift)));
}

function asUint64(value: bigint): bigint {
  return BigInt.asUintN(64, value);
}

function javaUtf8(value: string): Uint8Array {
  let normalized = '';
  for (let index = 0; index < value.length; index++) {
    const current = value.charCodeAt(index);
    if (current >= 0xd800 && current <= 0xdbff) {
      const next = value.charCodeAt(index + 1);
      if (next >= 0xdc00 && next <= 0xdfff) {
        normalized += value[index]! + value[index + 1]!;
        index++;
      } else normalized += '?';
    } else if (current >= 0xdc00 && current <= 0xdfff) normalized += '?';
    else normalized += value[index];
  }
  return new TextEncoder().encode(normalized);
}

function javaStringHash(value: string): number {
  let result = 0;
  for (let index = 0; index < value.length; index++) result = (31 * result + value.charCodeAt(index)) | 0;
  return result;
}

function javaLongHash(value: bigint): number {
  const unsigned = BigInt.asUintN(64, value);
  return Number(BigInt.asIntN(32, (unsigned ^ (unsigned >> 32n)) & 0xffff_ffffn));
}

function float32Hash(value: number): number {
  if (Number.isNaN(value)) return 0x7fc00000 | 0;
  const buffer = new ArrayBuffer(4);
  const view = new DataView(buffer);
  view.setFloat32(0, value, false);
  return view.getInt32(0, false);
}

function float64Hash(value: number): number {
  const bits = Number.isNaN(value)
    ? 0x7ff8000000000000n
    : (() => {
      const buffer = new ArrayBuffer(8);
      const view = new DataView(buffer);
      view.setFloat64(0, value, false);
      return view.getBigUint64(0, false);
    })();
  return Number(BigInt.asIntN(32, ((bits >> 32n) ^ bits) & 0xffff_ffffn));
}

function byteBufferHash(value: Uint8Array): number {
  let result = 1;
  for (let index = value.length - 1; index >= 0; index--) {
    const byte = value[index]!;
    result = (31 * result + (byte > 127 ? byte - 256 : byte)) | 0;
  }
  return result;
}

function bigIntegerHash(value: bigint): number {
  let magnitude = value < 0n ? -value : value;
  const words: number[] = [];
  for (; magnitude > 0n; magnitude >>= 32n) words.unshift(Number(magnitude & 0xffff_ffffn));
  const result = words.reduce((hash, word) => (Math.imul(31, hash) + word) | 0, 0);
  return value < 0n ? -result | 0 : result;
}

function toBigInt(value: unknown): bigint {
  if (typeof value === 'bigint') return value;
  if (typeof value === 'number' && Number.isSafeInteger(value)) return BigInt(value);
  throw new ConnectDataError('PartitionRouting cannot hash a non-integral int64 value');
}

function toInt32(value: number): number {
  return Number.isFinite(value) ? value | 0 : 0;
}

function readStringList(value: unknown): string[] {
  const fields = typeof value === 'string'
    ? value.split(',')
    : Array.isArray(value) && value.every((member) => typeof member === 'string')
      ? value as string[]
      : null;
  if (fields === null) throw new ConnectDataError('partition.payload.fields must be a comma-separated list');
  return fields.map((field) => field.trim());
}
