import iconvLite from 'iconv-lite';
import { ConnectDataError, Schema, Struct } from './data.js';
import {
  decimalFromBytes, decimalScale, javaFloatText, type Converter, type HeaderConverter, type SchemaAndValue,
} from './converter.js';
import { DECIMAL_SCHEMA_NAME, decimalSchema } from './decimal.js';

export interface StringConverterOptions {
  readonly encoding?: string;
}

export class StringConverter implements Converter, HeaderConverter {
  private encodeWith: TextEncoding = 'utf-8';
  private decodeWith: TextEncoding = 'utf-8';

  constructor(options: StringConverterOptions = {}) {
    if (options.encoding !== undefined) {
      this.encodeWith = normalizeEncoding(options.encoding);
      this.decodeWith = this.encodeWith;
    }
  }

  configure(config: Readonly<Record<string, unknown>>, isKey = false): void {
    const converterEncoding = readEncoding(config['converter.encoding'] ?? 'UTF-8');
    const keyOrValue = isKey ? 'key' : 'value';
    this.encodeWith = readEncoding(config[`${keyOrValue}.serializer.encoding`] ?? converterEncoding);
    this.decodeWith = readEncoding(config[`${keyOrValue}.deserializer.encoding`] ?? converterEncoding);
  }

  fromConnectData(_topic: string, schema: Schema | null, value: unknown): Uint8Array | null {
    if (value === null) return null;
    return encodeText(connectObjectString(value, schema), this.encodeWith);
  }

  toConnectData(_topic: string, value: Uint8Array | null): SchemaAndValue {
    return Object.freeze({
      schema: Schema.primitive('string', { optional: true }),
      value: value === null ? null : decodeText(value, this.decodeWith),
    });
  }

  fromConnectHeader(topic: string, _headerKey: string, schema: Schema | null, value: unknown): Uint8Array | null {
    return this.fromConnectData(topic, schema, value);
  }

  toConnectHeader(topic: string, _headerKey: string, value: Uint8Array | null): SchemaAndValue {
    return this.toConnectData(topic, value);
  }

  close(): void {}
}

export class ByteArrayConverter implements Converter, HeaderConverter {
  configure(_config: Readonly<Record<string, unknown>>, _isKey = false): void {}

  fromConnectData(_topic: string, schema: Schema | null, value: unknown): Uint8Array | null {
    if (schema !== null && schema.type !== 'bytes') {
      throw new ConnectDataError(`Invalid schema type for ByteArrayConverter: ${schema.type}`);
    }
    if (value !== null && !(value instanceof Uint8Array)) {
      throw new ConnectDataError(`ByteArrayConverter is not compatible with values of type ${typeof value}`);
    }
    return value as Uint8Array | null;
  }

  toConnectData(_topic: string, value: Uint8Array | null): SchemaAndValue {
    return Object.freeze({ schema: Schema.primitive('bytes', { optional: true }), value });
  }

  fromConnectHeader(topic: string, _headerKey: string, schema: Schema | null, value: unknown): Uint8Array | null {
    return this.fromConnectData(topic, schema, value);
  }

  toConnectHeader(topic: string, _headerKey: string, value: Uint8Array | null): SchemaAndValue {
    return this.toConnectData(topic, value);
  }

  close(): void {}
}

export class SimpleHeaderConverter implements HeaderConverter {
  configure(_config: Readonly<Record<string, unknown>>): void {}

  fromConnectHeader(_topic: string, _headerKey: string, schema: Schema | null, value: unknown): Uint8Array | null {
    if (value === null) return null;
    return Buffer.from(formatHeaderValue(value, schema), 'utf8');
  }

  toConnectHeader(_topic: string, _headerKey: string, value: Uint8Array | null): SchemaAndValue {
    if (value === null) return Object.freeze({ schema: null, value: null });
    const text = Buffer.from(value).toString('utf8');
    try {
      return parseHeaderValue(text);
    } catch {
      return Object.freeze({ schema: Schema.STRING_SCHEMA, value: text });
    }
  }

  close(): void {}
}

const DATE_NAME = 'org.apache.kafka.connect.data.Date';
const TIME_NAME = 'org.apache.kafka.connect.data.Time';
const TIMESTAMP_NAME = 'org.apache.kafka.connect.data.Timestamp';
const UNQUOTED_TIME = /(?:\d{4}-\d{2}-\d{2}T)?\d{2}:\d{2}:\d{2}\.\d{3}Z/y;

type TextEncoding = import('iconv-lite').Encoding;

function readEncoding(value: unknown): TextEncoding {
  if (typeof value !== 'string') throw new ConnectDataError('Converter encoding must be a string');
  return normalizeEncoding(value);
}

function normalizeEncoding(value: string): TextEncoding {
  if (!iconvLite.encodingExists(value)) throw new ConnectDataError(`Unsupported string converter encoding ${value}`);
  return value;
}

function encodeText(value: string, encoding: TextEncoding): Uint8Array {
  return iconvLite.encode(value, encoding);
}

function decodeText(value: Uint8Array, encoding: TextEncoding): string {
  return iconvLite.decode(Buffer.from(value), encoding, { stripBOM: false });
}

function connectObjectString(value: unknown, schema: Schema | null = null): string {
  if (typeof value === 'string') return value;
  const special = numberText(value, schema);
  if (special !== null) return special;
  if (typeof value === 'bigint' || typeof value === 'number' || typeof value === 'boolean') return String(value);
  if (value instanceof Uint8Array) return `[${[...value].join(', ')}]`;
  if (Array.isArray(value)) return `[${value.map((member) => connectObjectString(member, schema?.valueSchema)).join(', ')}]`;
  if (value instanceof Map) {
    return `{${[...value].map(([key, member]) =>
      `${connectObjectString(key, schema?.keySchema)}=${connectObjectString(member, schema?.valueSchema)}`).join(', ')}}`;
  }
  if (value instanceof Struct) {
    const entries = value.schema.fields.flatMap((field) => {
      const member = value.get(field.name);
      return member === null ? [] : [`${field.name}=${connectObjectString(member, field.schema)}`];
    });
    return `Struct{${entries.join(',')}}`;
  }
  if (value instanceof Date) return value.toString();
  if (value !== null && typeof value === 'object') {
    return `{${Object.entries(value).map(([key, member]) => `${key}=${connectObjectString(member)}`).join(', ')}}`;
  }
  return String(value);
}

/** The text of a value whose JavaScript form does not show it as Java does: floats and Decimal bytes. */
function numberText(value: unknown, schema: Schema | null | undefined): string | null {
  if (typeof value === 'number' && (schema?.type === 'float32' || schema?.type === 'float64')) {
    return javaFloatText(value, schema.type);
  }
  if (value instanceof Uint8Array && schema?.name === DECIMAL_SCHEMA_NAME) return decimalFromBytes(value, decimalScale(schema));
  return null;
}

interface ParsedHeaderValue {
  readonly schema: Schema | null;
  readonly value: unknown;
}

function parseHeaderValue(raw: string): SchemaAndValue {
  if (raw.length === 0) return Object.freeze({ schema: Schema.STRING_SCHEMA, value: '' });
  const trimmed = raw.trim();
  if (raw === 'null') return Object.freeze({ schema: null, value: null });
  if (raw === 'true') return Object.freeze({ schema: Schema.BOOLEAN_SCHEMA, value: true });
  if (raw === 'false') return Object.freeze({ schema: Schema.BOOLEAN_SCHEMA, value: false });
  if (trimmed.startsWith('[') || trimmed.startsWith('{')) {
    const parser = new HeaderValueParser(raw);
    const parsed = parser.parseRoot();
    return Object.freeze(parsed);
  }
  const temporal = parseTemporalHeader(trimmed);
  if (temporal !== null) return Object.freeze(temporal);
  const number = parseHeaderNumber(trimmed);
  if (number !== null) return Object.freeze(number);
  return Object.freeze({ schema: Schema.STRING_SCHEMA, value: raw });
}

class HeaderValueParser {
  private index = 0;

  constructor(private readonly source: string) {}

  parseRoot(): ParsedHeaderValue {
    this.skipWhitespace();
    const result = this.parseValue();
    this.skipWhitespace();
    if (this.index < this.source.length) throw new ConnectDataError('Header value has text after its end');
    return result;
  }

  private parseValue(): ParsedHeaderValue {
    this.skipWhitespace();
    const token = this.source[this.index];
    if (token === '[') return this.parseArray();
    if (token === '{') return this.parseMap();
    if (token === '"') return this.parseQuotedString();
    const literal = this.readToken().trim();
    if (literal === 'null') return { schema: null, value: null };
    if (literal === 'true') return { schema: Schema.BOOLEAN_SCHEMA, value: true };
    if (literal === 'false') return { schema: Schema.BOOLEAN_SCHEMA, value: false };
    const temporal = parseTemporalHeader(literal);
    if (temporal !== null) return temporal;
    const number = parseHeaderNumber(literal);
    if (number !== null) return number;
    throw new ConnectDataError(`Invalid embedded header value ${literal}`);
  }

  private parseArray(): ParsedHeaderValue {
    this.index++;
    this.skipWhitespace();
    const elements: ParsedHeaderValue[] = [];
    if (this.consume(']')) return { schema: Schema.array(Schema.primitive('string', { optional: true })), value: [] };
    while (true) {
      elements.push(this.parseValue());
      this.skipWhitespace();
      if (this.consume(']')) break;
      if (!this.consume(',')) throw new ConnectDataError('Array elements must be separated by commas');
      this.skipWhitespace();
      if (this.peek() === ']') throw new ConnectDataError('Array has an empty element');
    }
    const elementSchema = commonSchema(elements);
    if (elementSchema === null) return { schema: null, value: elements.map(schemalessValue) };
    const schema = elementSchema.withOptional(elements.some((element) => element.value === null));
    return {
      schema: Schema.array(schema),
      value: elements.map((element) => coerceHeaderValue(element, schema)),
    };
  }

  private parseMap(): ParsedHeaderValue {
    this.index++;
    this.skipWhitespace();
    const entries: Array<readonly [ParsedHeaderValue, ParsedHeaderValue]> = [];
    if (this.consume('}')) {
      return {
        schema: Schema.map(Schema.primitive('string'), Schema.primitive('string', { optional: true })),
        value: new Map(),
      };
    }
    while (true) {
      const key = this.parseValue();
      if (key.value === null) throw new ConnectDataError('Map keys cannot be null');
      this.skipWhitespace();
      if (!this.consume(':')) throw new ConnectDataError('Map entry is missing a colon');
      const member = this.parseValue();
      entries.push([key, member]);
      this.skipWhitespace();
      if (this.consume('}')) break;
      if (!this.consume(',')) throw new ConnectDataError('Map entries must be separated by commas');
      this.skipWhitespace();
      if (this.peek() === '}') throw new ConnectDataError('Map has an empty entry');
    }
    const keySchema = commonSchema(entries.map(([key]) => key));
    const valueSchema = commonSchema(entries.map(([, member]) => member));
    if (keySchema === null || valueSchema === null) {
      return { schema: null, value: new Map(entries.map(([key, member]) => [schemalessValue(key), schemalessValue(member)])) };
    }
    const optionalValueSchema = valueSchema.withOptional(entries.some(([, member]) => member.value === null));
    const schema = Schema.map(keySchema, optionalValueSchema);
    const value = new Map<unknown, unknown>(entries.map(([key, member]) => [
      coerceHeaderValue(key, keySchema),
      coerceHeaderValue(member, optionalValueSchema),
    ]));
    return { schema, value };
  }

  private parseQuotedString(): ParsedHeaderValue {
    this.index++;
    let value = '';
    while (this.index < this.source.length) {
      const character = this.source[this.index++]!;
      if (character === '"') {
        return parseTemporalHeader(value) ?? { schema: Schema.STRING_SCHEMA, value };
      }
      if (character !== '\\') {
        value += character;
        continue;
      }
      const escaped = this.source[this.index++];
      switch (escaped) {
        case '"': value += '"'; break;
        case '\\': value += '\\'; break;
        case 'n': value += '\n'; break;
        case 'r': value += '\r'; break;
        case 't': value += '\t'; break;
        case ':': value += ':'; break;
        default: throw new ConnectDataError('Invalid quoted header escape');
      }
    }
    throw new ConnectDataError('Unterminated quoted header value');
  }

  private readToken(): string {
    const start = this.index;
    UNQUOTED_TIME.lastIndex = start;
    const time = UNQUOTED_TIME.exec(this.source)?.[0];
    if (time !== undefined) {
      this.index += time.length;
      return time;
    }
    let escaped = false;
    while (this.index < this.source.length) {
      const character = this.source[this.index]!;
      if (!escaped && [',', ':', ']', '}'].includes(character)) break;
      this.index++;
      if (character === '\\') escaped = !escaped;
      else escaped = false;
    }
    return this.source.slice(start, this.index);
  }

  private skipWhitespace(): void {
    while (/\s/.test(this.peek() ?? '')) this.index++;
  }

  private consume(expected: string): boolean {
    if (this.source[this.index] !== expected) return false;
    this.index++;
    return true;
  }

  private peek(): string | undefined {
    return this.source[this.index];
  }
}

function parseHeaderNumber(value: string): ParsedHeaderValue | null {
  if (!/^[+-]?\d+(?:\.\d*)?(?:[eE][+-]?\d+)?$/.test(value)) return null;
  const match = /^([+-]?)(\d*)(?:\.(\d*))?(?:[eE]([+-]?\d+))?$/.exec(value);
  if (match === null) return null;
  const fraction = match[3] ?? '';
  const exponent = Number(match[4] ?? '0');
  const scale = fraction.length - exponent;
  const unscaled = BigInt(`${match[1] === '-' ? '-' : ''}${match[2] || '0'}${fraction}`);
  if (unscaled === 0n) return { schema: Schema.INT8_SCHEMA, value: 0 };
  const digits = match[2]!.length + fraction.length;
  const mayBeInteger = scale <= digits && digits - scale < 1_000;
  if (mayBeInteger && (scale <= 0 || unscaled % (10n ** BigInt(scale)) === 0n)) {
    const integral = scale > 0 ? unscaled / (10n ** BigInt(scale)) : unscaled * (10n ** BigInt(-scale));
    if (integral >= -(1n << 63n) && integral <= (1n << 63n) - 1n) {
      if (integral >= -128n && integral <= 127n) return { schema: Schema.INT8_SCHEMA, value: Number(integral) };
      if (integral >= -32_768n && integral <= 32_767n) return { schema: Schema.INT16_SCHEMA, value: Number(integral) };
      if (integral >= -2_147_483_648n && integral <= 2_147_483_647n) {
        return { schema: Schema.INT32_SCHEMA, value: Number(integral) };
      }
      return { schema: Schema.INT64_SCHEMA, value: integral };
    }
  }

  if (scale === 0) {
    return {
      schema: decimalSchema(scale),
      value: decimalToBytes(value, scale),
    };
  }
  const float32 = Math.fround(Number(value));
  if (Number.isFinite(float32)) return { schema: Schema.FLOAT32_SCHEMA, value: float32 };
  const float64 = Number(value);
  if (Number.isFinite(float64)) return { schema: Schema.FLOAT64_SCHEMA, value: float64 };
  const decimalBytes = decimalToBytes(value, scale);
  return {
    schema: decimalSchema(scale),
    value: decimalBytes,
  };
}

function commonSchema(values: readonly ParsedHeaderValue[]): Schema | null {
  const present = values.filter((value): value is ParsedHeaderValue & { schema: Schema } => value.schema !== null);
  if (values.some((value) => value.schema === null && value.value !== null)) return null;
  if (present.length === 0) return Schema.primitive('string');
  const schemas = present.map((value) => value.schema);
  const first = schemas[0]!;
  if (schemas.every((schema) => compatibleSchema(first, schema))) return first;
  const ranks = schemas.map(numericRank);
  if (ranks.some((rank) => rank < 0)) return null;
  const widest = Math.max(...ranks);
  return [Schema.INT8_SCHEMA, Schema.INT16_SCHEMA, Schema.INT32_SCHEMA, Schema.INT64_SCHEMA,
    Schema.FLOAT32_SCHEMA, Schema.FLOAT64_SCHEMA][widest] ?? null;
}

function compatibleSchema(left: Schema, right: Schema): boolean {
  return left.equals(right);
}

function numericRank(schema: Schema): number {
  if (schema.name !== undefined) return -1;
  switch (schema.type) {
    case 'int8': return 0;
    case 'int16': return 1;
    case 'int32': return 2;
    case 'int64': return 3;
    case 'float32': return 4;
    case 'float64': return 5;
    default: return -1;
  }
}

function parseTemporalHeader(value: string): ParsedHeaderValue | null {
  const date = /^(\d{4})-(\d{2})-(\d{2})$/.exec(value);
  if (date !== null) {
    const instant = utcDate(Number(date[1]), Number(date[2]), Number(date[3]), 0, 0, 0, 0);
    if (instant === null) return null;
    return {
      schema: Schema.primitive('int32', { name: 'org.apache.kafka.connect.data.Date', version: 1 }),
      value: Math.trunc(instant.getTime() / 86_400_000),
    };
  }

  const time = /^(\d{2}):(\d{2}):(\d{2})\.(\d{3})Z$/.exec(value);
  if (time !== null) {
    const hour = Number(time[1]);
    const minute = Number(time[2]);
    const second = Number(time[3]);
    const millisecond = Number(time[4]);
    if (hour > 23 || minute > 59 || second > 59) return null;
    return {
      schema: Schema.primitive('int32', { name: 'org.apache.kafka.connect.data.Time', version: 1 }),
      value: ((hour * 60 + minute) * 60 + second) * 1_000 + millisecond,
    };
  }

  const timestamp = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})\.(\d{3})Z$/.exec(value);
  if (timestamp !== null) {
    const instant = utcDate(
      Number(timestamp[1]), Number(timestamp[2]), Number(timestamp[3]),
      Number(timestamp[4]), Number(timestamp[5]), Number(timestamp[6]), Number(timestamp[7]),
    );
    if (instant === null) return null;
    return {
      schema: Schema.primitive('int64', { name: 'org.apache.kafka.connect.data.Timestamp', version: 1 }),
      value: BigInt(instant.getTime()),
    };
  }
  return null;
}

function utcDate(year: number, month: number, day: number, hour: number, minute: number, second: number, millisecond: number): Date | null {
  if (month < 1 || month > 12 || day < 1 || day > 31 || hour > 23 || minute > 59 || second > 59) return null;
  const value = new Date(0);
  value.setUTCFullYear(year, month - 1, day);
  value.setUTCHours(hour, minute, second, millisecond);
  if (value.getUTCFullYear() !== year || value.getUTCMonth() !== month - 1 || value.getUTCDate() !== day ||
    value.getUTCHours() !== hour || value.getUTCMinutes() !== minute || value.getUTCSeconds() !== second ||
    value.getUTCMilliseconds() !== millisecond) return null;
  return value;
}

function coerceHeaderValue(parsed: ParsedHeaderValue, schema: Schema): unknown {
  if (parsed.value === null) return null;
  if (parsed.schema === null || parsed.schema.type === schema.type) return parsed.value;
  if (schema.type === 'int64') return BigInt(parsed.value as number);
  if (schema.type === 'float32' || schema.type === 'float64') return Number(parsed.value);
  return parsed.value;
}

/** Lists and maps with values of different types have no schema, so their members must be readable without one. */
function schemalessValue({ schema, value }: ParsedHeaderValue): unknown {
  if (schema === null || value === null) return value;
  switch (schema.name) {
    case DECIMAL_SCHEMA_NAME: {
      const text = decimalFromBytes(value as Uint8Array, decimalScale(schema));
      return /^-?\d+$/.test(text) ? BigInt(text) : text;
    }
    case DATE_NAME: return new Date((value as number) * 86_400_000);
    case TIME_NAME:
    case TIMESTAMP_NAME: return new Date(Number(value));
  }
  switch (schema.type) {
    case 'int8': case 'int16': case 'int32': return BigInt(value as number);
    case 'float32': return Number(javaFloatText(value as number, 'float32'));
    case 'array': return (value as unknown[]).map((member) => schemalessValue({ schema: schema.valueSchema!, value: member }));
    case 'map': return new Map([...value as Map<unknown, unknown>].map(([key, member]) => [
      schemalessValue({ schema: schema.keySchema!, value: key }), schemalessValue({ schema: schema.valueSchema!, value: member }),
    ]));
    default: return value;
  }
}

function formatHeaderValue(value: unknown, schema: Schema | null | undefined, embedded = false): string {
  if (value === null) return 'null';
  if (typeof value === 'string') return embedded ? `"${escapeHeaderString(value)}"` : value;
  const text = numberText(value, schema) ?? temporalText(value, schema);
  if (text !== null) return text;
  if (typeof value === 'boolean' || typeof value === 'number' || typeof value === 'bigint') return String(value);
  if (value instanceof Uint8Array) {
    const encoded = Buffer.from(value).toString('base64');
    return embedded ? `"${encoded}"` : encoded;
  }
  if (value instanceof Date) return formatHeaderDate(value);
  if (value instanceof Struct) {
    return `{${value.schema.fields.map((field) =>
      `${formatHeaderValue(field.name, null, true)}:${formatHeaderValue(value.get(field.name), field.schema, true)}`).join(',')}}`;
  }
  if (Array.isArray(value)) return `[${value.map((member) => formatHeaderValue(member, schema?.valueSchema, true)).join(',')}]`;
  if (value instanceof Map) {
    return `{${[...value.entries()].map(([key, member]) =>
      `${formatHeaderValue(key, schema?.keySchema, true)}:${formatHeaderValue(member, schema?.valueSchema, true)}`).join(',')}}`;
  }
  if (typeof value === 'object') {
    return `{${Object.entries(value).map(([key, member]) =>
      `${formatHeaderValue(key, null, true)}:${formatHeaderValue(member, schema?.valueSchema, true)}`).join(',')}}`;
  }
  throw new ConnectDataError(`Cannot serialize header value of type ${typeof value}`);
}

function temporalText(value: unknown, schema: Schema | null | undefined): string | null {
  if (typeof value !== 'number' && typeof value !== 'bigint') return null;
  switch (schema?.name) {
    case DATE_NAME: return new Date(Number(value) * 86_400_000).toISOString().slice(0, 10);
    case TIME_NAME: return new Date(Number(value)).toISOString().slice(11);
    case TIMESTAMP_NAME: {
      const iso = new Date(Number(value)).toISOString();
      return iso.endsWith('T00:00:00.000Z') ? iso.slice(0, 10) : iso;
    }
    default: return null;
  }
}

function escapeHeaderString(value: string): string {
  return value.replaceAll('\\', '\\\\').replaceAll('"', '\\"');
}

function formatHeaderDate(value: Date): string {
  if (!Number.isFinite(value.getTime())) throw new ConnectDataError('Cannot serialize an invalid date header');
  const iso = value.toISOString();
  if (value.getTime() < 86_400_000) return iso.slice(11, 23) + 'Z';
  if (value.getTime() % 86_400_000 === 0) return iso.slice(0, 10);
  return iso;
}

function decimalToBytes(value: string, targetScale: number): Uint8Array {
  const match = /^([+-]?)(\d+)(?:\.(\d*))?(?:[eE]([+-]?\d+))?$/.exec(value);
  if (match === null) throw new ConnectDataError('Header decimal is not valid');
  const fraction = match[3] ?? '';
  const exponent = Number(match[4] ?? '0');
  if (!Number.isSafeInteger(exponent)) throw new ConnectDataError('Header decimal exponent is too large');
  let unscaled = BigInt(`${match[2]}${fraction}`) * (match[1] === '-' ? -1n : 1n);
  const actualScale = fraction.length - exponent;
  if (actualScale < targetScale) unscaled *= 10n ** BigInt(targetScale - actualScale);
  else if (actualScale > targetScale) unscaled /= 10n ** BigInt(actualScale - targetScale);
  let length = 1;
  while (unscaled < -(1n << BigInt(length * 8 - 1)) || unscaled >= (1n << BigInt(length * 8 - 1))) length++;
  let encoded = unscaled < 0n ? (1n << BigInt(length * 8)) + unscaled : unscaled;
  const bytes = Buffer.alloc(length);
  for (let index = length - 1; index >= 0; index--) {
    bytes[index] = Number(encoded & 0xffn);
    encoded >>= 8n;
  }
  return bytes;
}
