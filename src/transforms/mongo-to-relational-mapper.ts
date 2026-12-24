import { Binary, Decimal128, Double, EJSON, Int32, Long, ObjectId, Timestamp } from 'bson';
import { ConnectDataError, Schema, Struct, type SchemaFieldDefinition, type SchemaOptions } from '../connect/data.js';
import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';
import { Envelope } from '../connect/envelope.js';
import { convertMongoDocumentPair, parseExtendedJson } from './extract-new-document-state.js';

interface MappingField {
  readonly name: string;
  readonly path: readonly string[];
  readonly pointer: string;
  readonly schema: Schema;
}

interface CollectionMapping {
  readonly namespace: string;
  readonly schema: Schema;
  readonly fields: readonly MappingField[];
}

type JsonOutputMode = 'input' | 'canonical';

const MAPPING_PREFIX = 'schema.mapping.';
const JSON_SCHEMA_NAME = 'io.debezium.data.Json';

export class MongoToRelationalMapper<R extends ConnectRecord<R>> implements Transformation<R> {
  private jsonOutputMode: JsonOutputMode = 'input';
  private readonly mappings = new Map<string, CollectionMapping>();

  constructor(config: Readonly<Record<string, unknown>> = {}) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    const jsonOutputMode = readEnum(config['json.output.mode'], 'input', ['input', 'canonical'], 'json.output.mode');
    this.jsonOutputMode = jsonOutputMode;
    this.mappings.clear();
    for (const [key, raw] of Object.entries(config)) {
      if (!key.startsWith(MAPPING_PREFIX)) continue;
      const namespace = key.slice(MAPPING_PREFIX.length);
      const separator = namespace.indexOf('.');
      if (separator <= 0 || separator === namespace.length - 1 || namespace !== namespace.trim()) {
        throw new ConnectDataError('Schema mapping keys must identify a database and collection: ' + key);
      }
      if (typeof raw !== 'string') throw new ConnectDataError('Schema mapping values must be JSON strings: ' + key);
      this.mappings.set(namespace, parseMapping(namespace, raw));
    }
  }

  apply(record: R): R | null {
    if (!(record.value instanceof Struct) ||
      !Envelope.isEnvelopeSchema(record.valueSchema ?? record.value.schema)) return record;
    const original = record.value;
    const beforeField = original.schema.field(Envelope.FieldName.BEFORE);
    const afterField = original.schema.field(Envelope.FieldName.AFTER);
    if (beforeField === undefined || afterField === undefined ||
      beforeField.schema.type !== 'string' || afterField.schema.type !== 'string') return record;

    const beforeJson = original.get<unknown>(Envelope.FieldName.BEFORE);
    const afterJson = original.get<unknown>(Envelope.FieldName.AFTER);
    if (afterJson === null && ['c', 'u', 'r'].includes(String(original.get(Envelope.FieldName.OPERATION)))) {
      throw new ConnectDataError(
        'MongoToRelationalMapper requires a full after document for create, snapshot, and update events. ' +
        'Configure MongoDB to capture full post images for streaming updates.',
      );
    }
    const before = parseDocument(beforeJson, 'before');
    const after = parseDocument(afterJson, 'after');
    const mapping = this.mappingFor(original);
    const payload = mapping === null
      ? convertMongoDocumentPair(before, after, payloadSchemaName(record))
      : Object.freeze({
        schema: mapping.schema,
        before: mappingDocument(mapping, before, beforeJson, this.jsonOutputMode),
        after: mappingDocument(mapping, after, afterJson, this.jsonOutputMode),
      });
    const envelopeSchema = Schema.struct(original.schema.fields.map((field): SchemaFieldDefinition => {
      if (field.name === Envelope.FieldName.BEFORE || field.name === Envelope.FieldName.AFTER) {
        return { name: field.name, schema: payload.schema.withOptional() };
      }
      return { name: field.name, schema: field.schema };
    }), copySchemaOptions(original.schema));
    const envelope = new Struct(envelopeSchema);
    for (const field of original.schema.fields) {
      if (field.name === Envelope.FieldName.BEFORE) envelope.put(field.name, payload.before);
      else if (field.name === Envelope.FieldName.AFTER) envelope.put(field.name, payload.after);
      else envelope.put(field.name, original.get(field.name));
    }
    envelope.validate();
    return record.newRecord(
      record.topic,
      record.kafkaPartition,
      record.keySchema,
      record.key,
      envelopeSchema,
      envelope,
      record.timestamp,
      record.headers,
    );
  }

  close(): void {}

  private mappingFor(envelope: Struct): CollectionMapping | null {
    if (this.mappings.size === 0) return null;
    const sourceField = envelope.schema.field(Envelope.FieldName.SOURCE);
    const source = sourceField === undefined ? null : envelope.get<unknown>(Envelope.FieldName.SOURCE);
    if (!(source instanceof Struct) || source.schema.field('db') === undefined ||
      source.schema.field('collection') === undefined) {
      throw new ConnectDataError('Collection schema mappings require source.db and source.collection metadata');
    }
    const database = source.get<unknown>('db');
    const collection = source.get<unknown>('collection');
    if (typeof database !== 'string' || typeof collection !== 'string') {
      throw new ConnectDataError('Collection schema mappings require source.db and source.collection metadata');
    }
    return this.mappings.get(database + '.' + collection) ?? null;
  }
}

function parseMapping(namespace: string, input: string): CollectionMapping {
  let value: unknown;
  try {
    value = JSON.parse(input) as unknown;
  } catch (error) {
    throw new ConnectDataError('Schema mapping for ' + namespace + ' must be valid JSON', { cause: error });
  }
  if (!isObject(value) || Object.keys(value).length === 0) {
    throw new ConnectDataError('Schema mapping for ' + namespace + ' must be a non-empty JSON object');
  }
  const fields: MappingField[] = [];
  const definitions: SchemaFieldDefinition[] = [];
  for (const [name, rawDefinition] of Object.entries(value)) {
    if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(name)) {
      throw new ConnectDataError('Mapping output field names must match [A-Za-z_][A-Za-z0-9_]*: ' + name);
    }
    if (!isObject(rawDefinition)) throw new ConnectDataError('Mapping field ' + name + ' must be an object with path and type');
    const unknown = Object.keys(rawDefinition).filter((option) => !['path', 'type', 'scale', 'precision', 'length'].includes(option));
    if (unknown.length > 0) throw new ConnectDataError('Unknown option for mapping field ' + name + ': ' + unknown[0]);
    const pointer = rawDefinition.path;
    const type = rawDefinition.type;
    if (typeof pointer !== 'string' || typeof type !== 'string') {
      throw new ConnectDataError('Mapping field ' + name + ' requires string path and type values');
    }
    const schema = mappedSchema(type, rawDefinition);
    fields.push(Object.freeze({ name, pointer, path: parsePointer(pointer), schema }));
    definitions.push({ name, schema });
  }
  return Object.freeze({
    namespace,
    schema: Schema.struct(definitions, { name: namespace + '.Value', optional: true }),
    fields: Object.freeze(fields),
  });
}

function mappedSchema(type: string, options: Record<string, unknown>): Schema {
  const scale = integerOption(options.scale, 'scale');
  const precision = integerOption(options.precision, 'precision');
  const length = integerOption(options.length, 'length');
  const logicalTypes = new Map<string, { type: 'int32' | 'int64' | 'string' | 'bytes'; parameters?: Record<string, string> }>([
    ['io.debezium.time.Date', { type: 'int32' }],
    ['io.debezium.time.Timestamp', { type: 'int64' }],
    ['io.debezium.time.MicroTimestamp', { type: 'int64' }],
    ['io.debezium.time.NanoTimestamp', { type: 'int64' }],
    ['io.debezium.time.Time', { type: 'int32' }],
    ['io.debezium.time.MicroTime', { type: 'int64' }],
    ['io.debezium.time.NanoTime', { type: 'int64' }],
    ['io.debezium.time.Year', { type: 'int32' }],
    ['io.debezium.time.MicroDuration', { type: 'int64' }],
    ['io.debezium.time.NanoDuration', { type: 'int64' }],
    ['io.debezium.time.ZonedTimestamp', { type: 'string' }],
    ['io.debezium.time.ZonedTime', { type: 'string' }],
    ['io.debezium.data.Json', { type: 'string' }],
    ['io.debezium.data.Uuid', { type: 'string' }],
    ['io.debezium.data.Bits', { type: 'bytes', ...(length === null ? {} : { parameters: { length: String(length) } }) }],
    ['org.apache.kafka.connect.data.Timestamp', { type: 'int64' }],
    ['org.apache.kafka.connect.data.Date', { type: 'int32' }],
    ['org.apache.kafka.connect.data.Time', { type: 'int32' }],
  ]);
  if ((scale !== null || precision !== null) && type !== 'org.apache.kafka.connect.data.Decimal') {
    throw new ConnectDataError('scale and precision apply only to org.apache.kafka.connect.data.Decimal');
  }
  if (length !== null && type !== 'io.debezium.data.Bits') {
    throw new ConnectDataError('length applies only to io.debezium.data.Bits');
  }
  if (type === 'org.apache.kafka.connect.data.Decimal') {
    if (scale === null || scale < 0) throw new ConnectDataError('Decimal requires an explicit non-negative scale');
    if (precision !== null && (precision <= 0 || precision < scale)) {
      throw new ConnectDataError('Decimal precision must be positive and at least scale');
    }
    return Schema.primitive('bytes', {
      name: type,
      optional: true,
      parameters: {
        scale: String(scale),
        ...(precision === null ? {} : { 'connect.decimal.precision': String(precision) }),
      },
    });
  }
  if (type === 'io.debezium.data.VariableScaleDecimal') {
    return Schema.struct([
      { name: 'scale', schema: Schema.INT32_SCHEMA },
      { name: 'value', schema: Schema.BYTES_SCHEMA },
    ], { name: type, version: 1, optional: true });
  }
  const logical = logicalTypes.get(type);
  if (logical !== undefined) {
    if (type === 'io.debezium.data.Bits' && (length === null || length <= 0)) {
      throw new ConnectDataError('Bits requires a positive length');
    }
    return Schema.primitive(logical.type, {
      name: type,
      optional: true,
      ...(logical.parameters === undefined ? {} : { parameters: logical.parameters }),
    });
  }
  const primitives: Record<string, 'int8' | 'int16' | 'int32' | 'int64' | 'float32' | 'float64' | 'boolean' | 'string' | 'bytes'> = {
    int8: 'int8', int16: 'int16', int32: 'int32', integer: 'int32', int64: 'int64', long: 'int64',
    float32: 'float32', float: 'float32', float64: 'float64', double: 'float64',
    boolean: 'boolean', string: 'string', bytes: 'bytes',
  };
  const primitive = primitives[type.toLowerCase()];
  if (primitive === undefined) throw new ConnectDataError('Unsupported MongoDB mapping type: ' + type);
  return Schema.primitive(primitive, { optional: true });
}

function mappingDocument(
  mapping: CollectionMapping,
  document: Readonly<Record<string, unknown>> | null,
  originalJson: unknown,
  jsonOutputMode: JsonOutputMode,
): Struct | null {
  if (document === null) return null;
  const result = new Struct(mapping.schema);
  for (const field of mapping.fields) {
    const selected = readPointer(document, field.path);
    result.put(field.name, convertMappedValue(selected, field.schema, field.pointer, originalJson, jsonOutputMode));
  }
  return result.validate();
}

function convertMappedValue(value: unknown, schema: Schema, pointer: string, originalJson: unknown, mode: JsonOutputMode): unknown {
  if (value === null || value === undefined) return null;
  switch (schema.name) {
    case JSON_SCHEMA_NAME:
      if (mode === 'input' && pointer.length === 0 && typeof originalJson === 'string') return originalJson;
      return EJSON.stringify(value, null, 2, { relaxed: false });
    case 'io.debezium.data.Uuid':
      if (value instanceof Binary) {
        try {
          return value.toUUID().toString();
        } catch (error) {
          throw new ConnectDataError('UUID mapping requires BSON UUID binary subtype 4', { cause: error });
        }
      }
      if (typeof value !== 'string') throw new ConnectDataError('UUID mapping requires a BSON UUID binary or string');
      return value;
    case 'io.debezium.data.Bits': {
      if (!(value instanceof Binary)) throw new ConnectDataError('Bits mapping requires a BSON binary value');
      const bytes = value.buffer.subarray(0, value.position);
      const length = Number(schema.parameters.length);
      if (bitLength(bytes) > length) throw new ConnectDataError('Binary value exceeds the configured bit length');
      return bytes;
    }
    case 'org.apache.kafka.connect.data.Decimal':
      return encodeDecimal(decimalText(value), Number(schema.parameters.scale));
    case 'org.apache.kafka.connect.data.Timestamp':
    case 'io.debezium.time.Timestamp':
      return BigInt(timestampMillis(value));
    case 'io.debezium.time.MicroTimestamp':
      return BigInt(timestampMillis(value)) * 1_000n;
    case 'io.debezium.time.NanoTimestamp':
      return BigInt(timestampMillis(value)) * 1_000_000n;
    case 'org.apache.kafka.connect.data.Date':
    case 'io.debezium.time.Date':
      return Math.floor(timestampMillis(value) / 86_400_000);
    case 'org.apache.kafka.connect.data.Time':
    case 'io.debezium.time.Time':
      return millisOfDay(value);
    case 'io.debezium.time.MicroTime':
      return BigInt(millisOfDay(value)) * 1_000n;
    case 'io.debezium.time.NanoTime':
      return BigInt(millisOfDay(value)) * 1_000_000n;
    case 'io.debezium.time.ZonedTimestamp':
      return value instanceof Date ? value.toISOString() : String(value);
    case 'io.debezium.time.ZonedTime':
      return value instanceof Date ? value.toISOString().split('T')[1] : String(value);
    case 'io.debezium.time.Year':
      return value instanceof Date ? value.getUTCFullYear() : checkedNumber(value, 'int32');
    case 'io.debezium.time.MicroDuration':
    case 'io.debezium.time.NanoDuration':
      return integerValue(value);
    case 'io.debezium.data.VariableScaleDecimal': {
      const parts = decimalParts(decimalText(value));
      return new Struct(schema).put('scale', parts.scale).put('value', integerBytes(parts.unscaled)).validate();
    }
    default:
      break;
  }
  switch (schema.type) {
    case 'int8':
    case 'int16':
    case 'int32':
      return checkedNumber(value, schema.type);
    case 'int64':
      return integerValue(value);
    case 'float32':
      return Math.fround(finiteNumber(value));
    case 'float64':
      return finiteNumber(value);
    case 'boolean':
      if (typeof value === 'boolean') return value;
      if (typeof value === 'string' && /^(true|false)$/i.test(value)) return value.toLowerCase() === 'true';
      throw new ConnectDataError('Expected a BSON boolean or a true/false string');
    case 'string':
      if (typeof value === 'string') return value;
      if (value instanceof ObjectId) return value.toHexString();
      if (value instanceof Decimal128 || value instanceof Long || value instanceof Int32 || value instanceof Double) return value.toString();
      if (typeof value === 'number' || typeof value === 'bigint' || typeof value === 'boolean') return String(value);
      if (value instanceof Date) return value.toISOString();
      throw new ConnectDataError('Expected a scalar value for string mapping');
    case 'bytes':
      if (value instanceof Binary) return value.buffer.subarray(0, value.position);
      if (value instanceof Uint8Array) return value;
      throw new ConnectDataError('Expected a BSON binary value');
    default:
      throw new ConnectDataError('Unsupported MongoDB mapping type: ' + schema.type);
  }
}

function parseDocument(value: unknown, field: string): Readonly<Record<string, unknown>> | null {
  if (value === null) return null;
  if (typeof value !== 'string') throw new ConnectDataError('MongoDB ' + field + ' must be an Extended JSON string');
  let document: unknown;
  try {
    document = parseExtendedJson(value);
  } catch (error) {
    throw new ConnectDataError('MongoDB ' + field + ' contains invalid Extended JSON', { cause: error });
  }
  if (!isObject(document)) throw new ConnectDataError('MongoDB ' + field + ' must encode a BSON document');
  return document;
}

function parsePointer(pointer: string): readonly string[] {
  if (pointer.length === 0) return Object.freeze([]);
  if (!pointer.startsWith('/')) {
    throw new ConnectDataError("Document paths must be JSON Pointers beginning with '/', or empty for the whole document");
  }
  const tokens = pointer.slice(1).split('/').map((token) => {
    for (let index = 0; index < token.length; index++) {
      if (token[index] === '~' && (!['0', '1'].includes(token[index + 1] ?? ''))) {
        throw new ConnectDataError("Invalid JSON Pointer escape; use '~0' for '~' and '~1' for '/'");
      }
      if (token[index] === '~') index++;
    }
    return token.replaceAll('~1', '/').replaceAll('~0', '~');
  });
  return Object.freeze(tokens);
}

function readPointer(document: Readonly<Record<string, unknown>>, path: readonly string[]): unknown {
  let current: unknown = document;
  for (const token of path) {
    if (Array.isArray(current)) {
      if (!/^(0|[1-9][0-9]*)$/.test(token)) return null;
      current = current[Number(token)];
    } else if (isObject(current)) {
      current = current[token];
    } else return null;
    if (current === undefined) return null;
  }
  return current;
}

function payloadSchemaName<R extends ConnectRecord<R>>(record: R): string | undefined {
  const name = record.valueSchema?.name;
  if (name === undefined) return record.topic ?? undefined;
  return Envelope.isEnvelopeSchema(name) ? name.slice(0, -Envelope.SCHEMA_NAME_SUFFIX.length) : name;
}

function copySchemaOptions(schema: Schema): SchemaOptions {
  return {
    optional: schema.optional,
    parameters: schema.parameters,
    ...(schema.name === undefined ? {} : { name: schema.name }),
    ...(schema.version === undefined ? {} : { version: schema.version }),
    ...(schema.doc === undefined ? {} : { doc: schema.doc }),
    ...(schema.hasDefaultValue ? { defaultValue: schema.defaultValue } : {}),
  };
}

function integerOption(value: unknown, field: string): number | null {
  if (value === undefined) return null;
  if (typeof value !== 'number' || !Number.isInteger(value) || value < -2_147_483_648 || value > 2_147_483_647) {
    throw new ConnectDataError('Mapping option ' + field + ' must be a 32-bit integer');
  }
  return value;
}

function integerValue(value: unknown): bigint {
  const text = decimalText(value);
  if (!/^[+-]?\d+$/.test(text)) throw new ConnectDataError('Expected an integer value');
  return BigInt(text);
}

function checkedNumber(value: unknown, type: 'int8' | 'int16' | 'int32'): number {
  const integer = integerValue(value);
  const bounds = type === 'int8' ? [-128n, 127n] : type === 'int16' ? [-32_768n, 32_767n] : [-2_147_483_648n, 2_147_483_647n];
  if (integer < bounds[0]! || integer > bounds[1]!) throw new ConnectDataError('Value is outside the ' + type.toUpperCase() + ' range');
  return Number(integer);
}

function finiteNumber(value: unknown): number {
  const parsed = Number(decimalText(value));
  if (!Number.isFinite(parsed)) throw new ConnectDataError('Expected a finite BSON number');
  return parsed;
}

function decimalText(value: unknown): string {
  if (value instanceof Decimal128 || value instanceof Long || value instanceof Int32 || value instanceof Double) return value.toString();
  if (typeof value === 'number' || typeof value === 'bigint' || typeof value === 'string') return String(value);
  throw new ConnectDataError('Expected a BSON number or numeric string');
}

function timestampMillis(value: unknown): number {
  if (value instanceof Date) return value.getTime();
  if (value instanceof Timestamp) return value.t * 1_000;
  const numeric = finiteNumber(value);
  if (!Number.isSafeInteger(numeric)) throw new ConnectDataError('Expected a millisecond timestamp');
  return numeric;
}

function millisOfDay(value: unknown): number {
  const milliseconds = timestampMillis(value);
  return milliseconds - Math.floor(milliseconds / 86_400_000) * 86_400_000;
}

function encodeDecimal(text: string, scale: number): Uint8Array {
  const parts = decimalParts(text);
  const shift = scale - parts.scale;
  if (Math.abs(shift) > 1000) throw new ConnectDataError('Decimal scale is out of range');
  if (shift < 0 && parts.unscaled % 10n ** BigInt(-shift) !== 0n) {
    throw new ConnectDataError('Decimal value requires rounding at the configured scale');
  }
  const unscaled = shift >= 0
    ? parts.unscaled * 10n ** BigInt(shift)
    : parts.unscaled / 10n ** BigInt(-shift);
  return integerBytes(unscaled);
}

function decimalParts(text: string): { readonly scale: number; readonly unscaled: bigint } {
  const match = /^([+-]?)(\d+)(?:\.(\d*))?(?:[eE]([+-]?\d+))?$/.exec(text);
  if (match === null) throw new ConnectDataError('Expected a decimal number');
  const sign = match[1] === '-' ? -1n : 1n;
  const fraction = match[3] ?? '';
  const exponent = Number(match[4] ?? '0');
  let scale = fraction.length - exponent;
  let unscaled = sign * BigInt((match[2] ?? '0') + fraction);
  if (!Number.isInteger(scale) || Math.abs(scale) > 1000) throw new ConnectDataError('Decimal scale is out of range');
  if (scale < 0) {
    unscaled *= 10n ** BigInt(-scale);
    scale = 0;
  }
  return { scale, unscaled };
}

function integerBytes(unscaled: bigint): Uint8Array {
  if (unscaled === 0n) return Uint8Array.of(0);
  let length = Math.max(1, Math.ceil((unscaled < 0n ? (~unscaled) : unscaled).toString(2).length / 8));
  while (true) {
    const modulus = 1n << BigInt(length * 8);
    const twos = unscaled < 0n ? modulus + unscaled : unscaled;
    const leading = twos >> BigInt((length - 1) * 8);
    if ((unscaled >= 0n && leading < 0x80n) || (unscaled < 0n && leading >= 0x80n)) {
      const bytes = new Uint8Array(length);
      let current = twos;
      for (let index = length - 1; index >= 0; index--) {
        bytes[index] = Number(current & 0xffn);
        current >>= 8n;
      }
      return bytes;
    }
    length++;
  }
}

function bitLength(bytes: Uint8Array): number {
  for (let index = bytes.length - 1; index >= 0; index--) {
    const value = bytes[index]!;
    if (value !== 0) return index * 8 + 32 - Math.clz32(value);
  }
  return 0;
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function readEnum<const T extends string>(value: unknown, defaultValue: T, allowed: readonly T[], name: string): T {
  if (value === undefined) return defaultValue;
  if (typeof value !== 'string' || !allowed.includes(value as T)) {
    throw new ConnectDataError(name + ' must be one of ' + allowed.join(', '));
  }
  return value as T;
}
