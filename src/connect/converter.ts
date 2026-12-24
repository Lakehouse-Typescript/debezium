import { ConnectDataError, Schema, Struct, type SchemaFieldDefinition, type SchemaOptions } from './data.js';
import type { RecordHeader } from './record.js';

export interface SchemaAndValue {
  readonly schema: Schema | null;
  readonly value: unknown;
}

export interface Converter {
  configure(config: Readonly<Record<string, unknown>>, isKey: boolean): void;
  fromConnectData(topic: string, schema: Schema | null, value: unknown, headers?: readonly RecordHeader[]): Uint8Array | null;
  toConnectData(topic: string, value: Uint8Array | null): SchemaAndValue;
  fromConnectDataAsync?(
    topic: string,
    schema: Schema | null,
    value: unknown,
    headers?: readonly RecordHeader[],
  ): Promise<Uint8Array | null>;
  toConnectDataAsync?(topic: string, value: Uint8Array | null): Promise<SchemaAndValue>;
  close(): void;
}

export interface HeaderConverter {
  configure?(config: Readonly<Record<string, unknown>>): void;
  fromConnectHeader(topic: string, headerKey: string, schema: Schema | null, value: unknown): Uint8Array | null;
  toConnectHeader(topic: string, headerKey: string, value: Uint8Array | null): SchemaAndValue;
  fromConnectHeaderAsync?(
    topic: string,
    headerKey: string,
    schema: Schema | null,
    value: unknown,
  ): Promise<Uint8Array | null>;
  toConnectHeaderAsync?(topic: string, headerKey: string, value: Uint8Array | null): Promise<SchemaAndValue>;
  close?(): void;
}

export function fromConnectDataAsync(
  converter: Converter,
  topic: string,
  schema: Schema | null,
  value: unknown,
  headers?: readonly RecordHeader[],
): Promise<Uint8Array | null> {
  return converter.fromConnectDataAsync === undefined
    ? Promise.resolve(converter.fromConnectData(topic, schema, value, headers))
    : converter.fromConnectDataAsync(topic, schema, value, headers);
}

export function toConnectDataAsync(
  converter: Converter,
  topic: string,
  value: Uint8Array | null,
): Promise<SchemaAndValue> {
  return converter.toConnectDataAsync === undefined
    ? Promise.resolve(converter.toConnectData(topic, value))
    : converter.toConnectDataAsync(topic, value);
}

export function fromConnectHeaderAsync(
  converter: HeaderConverter,
  topic: string,
  headerKey: string,
  schema: Schema | null,
  value: unknown,
): Promise<Uint8Array | null> {
  return converter.fromConnectHeaderAsync === undefined
    ? Promise.resolve(converter.fromConnectHeader(topic, headerKey, schema, value))
    : converter.fromConnectHeaderAsync(topic, headerKey, schema, value);
}

export function toConnectHeaderAsync(
  converter: HeaderConverter,
  topic: string,
  headerKey: string,
  value: Uint8Array | null,
): Promise<SchemaAndValue> {
  return converter.toConnectHeaderAsync === undefined
    ? Promise.resolve(converter.toConnectHeader(topic, headerKey, value))
    : converter.toConnectHeaderAsync(topic, headerKey, value);
}

export type DecimalFormat = 'BASE64' | 'NUMERIC';

export interface JsonConverterOptions {
  readonly schemasEnable?: boolean;
  readonly replaceNullWithDefault?: boolean;
  readonly decimalFormat?: DecimalFormat;
}

export class JsonConverter implements Converter, HeaderConverter {
  private schemasEnable = true;
  private replaceNullWithDefault = true;
  private decimalFormat: DecimalFormat = 'BASE64';
  // Schemas are immutable and shared by the records of a table. Their text is usually longer than that of the record.
  private schemaTexts = new WeakMap<Schema, string>();

  constructor(options: JsonConverterOptions = {}) {
    this.configure({
      ...(options.schemasEnable === undefined ? {} : { 'schemas.enable': options.schemasEnable }),
      ...(options.replaceNullWithDefault === undefined
        ? {}
        : { 'replace.null.with.default': options.replaceNullWithDefault }),
      ...(options.decimalFormat === undefined ? {} : { 'decimal.format': options.decimalFormat }),
    }, false);
  }

  configure(config: Readonly<Record<string, unknown>>, _isKey = false): void {
    this.schemaTexts = new WeakMap();
    this.schemasEnable = readBoolean(config['schemas.enable'], true, 'schemas.enable');
    this.replaceNullWithDefault = readBoolean(
      config['replace.null.with.default'],
      true,
      'replace.null.with.default',
    );
    const decimalFormat = config['decimal.format'];
    if (decimalFormat === undefined) {
      this.decimalFormat = 'BASE64';
    } else if (typeof decimalFormat === 'string' && decimalFormat.toUpperCase() === 'BASE64') {
      this.decimalFormat = 'BASE64';
    } else if (typeof decimalFormat === 'string' && decimalFormat.toUpperCase() === 'NUMERIC') {
      this.decimalFormat = 'NUMERIC';
    } else {
      throw new ConnectDataError('decimal.format must be BASE64 or NUMERIC');
    }
  }

  fromConnectData(_topic: string, schema: Schema | null, value: unknown, _headers?: readonly RecordHeader[]): Uint8Array | null {
    if (schema === null && value === null) return null;
    const payload = writeJson(this.toJsonValue(schema, value), quoteLikeJackson);
    return Buffer.from(this.schemasEnable ? `{"schema":${this.schemaText(schema)},"payload":${payload}}` : payload, 'utf8');
  }

  private schemaText(schema: Schema | null): string {
    if (schema === null) return 'null';
    let text = this.schemaTexts.get(schema);
    if (text === undefined) {
      text = writeJson(this.asJsonSchema(schema), quoteLikeJackson);
      this.schemaTexts.set(schema, text);
    }
    return text;
  }

  toConnectData(_topic: string, value: Uint8Array | null): SchemaAndValue {
    if (value === null || (value.length === 0 && !this.schemasEnable)) {
      return Object.freeze({ schema: null, value: null });
    }
    let json: JsonValue;
    try {
      json = new JsonParser(Buffer.from(value).toString('utf8')).parse();
    } catch (error) {
      throw new ConnectDataError('Input is not valid JSON', { cause: error });
    }

    let schema: Schema | null;
    let payload: JsonValue;
    if (this.schemasEnable) {
      if (!isRecord(json) || Object.keys(json).length !== 2 ||
        !Object.hasOwn(json, 'schema') || !Object.hasOwn(json, 'payload')) {
        throw new ConnectDataError(
          'JsonConverter with schemas.enable requires an object with exactly schema and payload fields',
        );
      }
      schema = this.asConnectSchema(json['schema']);
      payload = json['payload'] as JsonValue;
    } else {
      schema = null;
      payload = json;
    }

    return Object.freeze({
      schema,
      value: this.toConnectValue(schema, payload, this.replaceNullWithDefault),
    });
  }

  fromConnectHeader(topic: string, _headerKey: string, schema: Schema | null, value: unknown): Uint8Array | null {
    return this.fromConnectData(topic, schema, value);
  }

  toConnectHeader(topic: string, _headerKey: string, value: Uint8Array | null): SchemaAndValue {
    return this.toConnectData(topic, value);
  }

  asJsonSchema(schema: Schema | null): JsonObject | null {
    if (schema === null) return null;
    const json: JsonObject = { type: schema.type === 'float32' ? 'float' : schema.type === 'float64' ? 'double' : schema.type };
    switch (schema.type) {
      case 'array':
        json['items'] = this.asJsonSchema(schema.valueSchema!);
        break;
      case 'map':
        json['keys'] = this.asJsonSchema(schema.keySchema!);
        json['values'] = this.asJsonSchema(schema.valueSchema!);
        break;
      case 'struct':
        json['fields'] = schema.fields.map((field) => ({
          ...this.asJsonSchema(field.schema)!,
          field: field.name,
        }));
        break;
      default:
        break;
    }
    json['optional'] = schema.optional;
    if (schema.name !== undefined) json['name'] = schema.name;
    if (schema.version !== undefined) json['version'] = schema.version;
    if (schema.doc !== undefined) json['doc'] = schema.doc;
    if (Object.keys(schema.parameters).length > 0) json['parameters'] = { ...schema.parameters };
    if (schema.hasDefaultValue && schema.defaultValue !== null) {
      json['default'] = this.toJsonValue(schema, schema.defaultValue, true);
    }
    return json;
  }

  asConnectSchema(json: unknown): Schema | null {
    if (json === null) return null;
    if (!isRecord(json) || typeof json['type'] !== 'string') {
      throw new ConnectDataError('Schema must contain a string type field');
    }

    const type = json['type'] === 'float' ? 'float32' : json['type'] === 'double' ? 'float64' : json['type'];
    const options: SchemaOptions = this.schemaOptions(json);
    let fields: SchemaFieldDefinition[] = [];
    let keySchema: Schema | undefined;
    let valueSchema: Schema | undefined;
    if (type === 'array') {
      if (!Object.hasOwn(json, 'items')) throw new ConnectDataError('Array schema did not specify its element type');
      valueSchema = this.asConnectSchema(json['items']) ?? undefined;
      if (valueSchema === undefined) throw new ConnectDataError('Array element schema cannot be null');
    } else if (type === 'map') {
      if (!Object.hasOwn(json, 'keys')) throw new ConnectDataError('Map schema did not specify its key type');
      if (!Object.hasOwn(json, 'values')) throw new ConnectDataError('Map schema did not specify its value type');
      keySchema = this.asConnectSchema(json['keys']) ?? undefined;
      valueSchema = this.asConnectSchema(json['values']) ?? undefined;
      if (keySchema === undefined || valueSchema === undefined) {
        throw new ConnectDataError('Map key and value schemas cannot be null');
      }
    } else if (type === 'struct') {
      const jsonFields = json['fields'];
      if (!Array.isArray(jsonFields)) throw new ConnectDataError('Struct schema fields must be an array');
      fields = jsonFields.map((field, index) => {
        if (!isRecord(field) || typeof field['field'] !== 'string') {
          throw new ConnectDataError(`Struct schema field ${index} must have a string field name`);
        }
        const fieldSchema = this.asConnectSchema(field);
        if (fieldSchema === null) throw new ConnectDataError(`Struct schema field ${field['field']} has no schema`);
        return { name: field['field'], schema: fieldSchema };
      });
    } else if (!isPrimitiveSchemaType(type)) {
      throw new ConnectDataError(`Unknown schema type ${type}`);
    }

    const build = (schemaOptions: SchemaOptions): Schema => {
      if (type === 'array') return Schema.array(valueSchema!, schemaOptions);
      if (type === 'map') return Schema.map(keySchema!, valueSchema!, schemaOptions);
      if (type === 'struct') return Schema.struct(fields, schemaOptions);
      return Schema.primitive(type, schemaOptions);
    };

    const baseSchema = build(options);
    if (!Object.hasOwn(json, 'default') || json['default'] === null) return baseSchema;
    const defaultValue = this.toConnectValue(baseSchema, json['default'] as JsonValue, false);
    return build({ ...options, defaultValue });
  }

  close(): void {
    // The JSON converter holds no external resources.
  }

  private schemaOptions(json: JsonObject): SchemaOptions {
    const options: {
      name?: string;
      version?: number;
      doc?: string;
      optional: boolean;
      parameters?: Readonly<Record<string, string>>;
    } = { optional: false };
    if (json['optional'] === true) options.optional = true;
    if (typeof json['name'] === 'string') options.name = json['name'];
    if (json['version'] instanceof JsonNumber && json['version'].isInteger) {
      const version = Number(json['version'].value);
      if (!Number.isSafeInteger(version)) throw new ConnectDataError('Schema version must be a safe integer');
      options.version = version;
    } else if (typeof json['version'] === 'number' && Number.isSafeInteger(json['version'])) {
      options.version = json['version'];
    }
    if (typeof json['doc'] === 'string') options.doc = json['doc'];
    if (isRecord(json['parameters'])) {
      if (Object.values(json['parameters']).some((value) => typeof value !== 'string')) {
        throw new ConnectDataError('Schema parameters must be a string-valued object');
      }
      options.parameters = json['parameters'] as Readonly<Record<string, string>>;
    }
    return options;
  }

  private toJsonValue(schema: Schema | null, value: unknown, isDefault = false): unknown {
    if (value === null) {
      if (schema === null) return null;
      if (schema.hasDefaultValue && schema.defaultValue !== null && this.replaceNullWithDefault) {
        return this.toJsonValue(schema, schema.defaultValue, true);
      }
      if (schema.optional) return null;
      throw new ConnectDataError('Cannot convert null for a required schema');
    }

    if (schema === null) return this.toJsonWithoutSchema(value);
    if (schema.type === 'struct' && value instanceof Struct && isDefault &&
      !schema.equals(value.schema) && sameSchemaShape(schema, value.schema)) {
      value = rebindStruct(value, schema);
    }
    schema.validate(value);

    if (schema.name === DECIMAL_LOGICAL_NAME && this.decimalFormat === 'NUMERIC') {
      return new JsonNumber(decimalFromBytes(value as Uint8Array, decimalScale(schema)).toString());
    }

    switch (schema.type) {
      case 'float32':
      case 'float64':
        return jsonFloat(value as number, schema.type);
      case 'bytes':
        return Buffer.from(value as Uint8Array).toString('base64');
      case 'array':
        return (value as readonly unknown[]).map((member) => this.toJsonValue(schema.valueSchema!, member));
      case 'map':
        return this.mapToJson(schema, value);
      case 'struct': {
        const struct = value as Struct;
        return new JsonFields(schema.fields.map((field) => [
          field.name,
          this.toJsonValue(field.schema, struct.get(field.name)),
        ]));
      }
      default:
        return value;
    }
  }

  private toJsonWithoutSchema(value: unknown): unknown {
    if (value === null) return null;
    if (typeof value === 'bigint') return assertInt64(value);
    if (typeof value === 'number') return Number.isSafeInteger(value) ? value : jsonFloat(value, 'float64');
    if (typeof value === 'boolean' || typeof value === 'string') return value;
    if (value instanceof Uint8Array) return Buffer.from(value).toString('base64');
    if (value instanceof Date) return value.toISOString();
    if (Array.isArray(value)) return value.map((member) => this.toJsonWithoutSchema(member));
    if (value instanceof Struct) {
      return new JsonFields(value.entries().map(([key, member]) => [key, this.toJsonWithoutSchema(member)]));
    }
    if (value instanceof Map) {
      const entries = [...value.entries()];
      if (entries.every(([key]) => typeof key === 'string')) {
        return new JsonFields(entries.map(([key, member]) => [key, this.toJsonWithoutSchema(member)]));
      }
      return entries.map(([key, member]) => [this.toJsonWithoutSchema(key), this.toJsonWithoutSchema(member)]);
    }
    if (isRecord(value)) {
      return Object.fromEntries(Object.entries(value).map(([key, member]) => [key, this.toJsonWithoutSchema(member)]));
    }
    throw new ConnectDataError(`No-schema JSON conversion does not support ${typeof value}`);
  }

  private mapToJson(schema: Schema | null, value: unknown): unknown {
    const entries = value instanceof Map ? [...value.entries()] : isRecord(value) ? Object.entries(value) : null;
    if (entries === null) throw new ConnectDataError('Map value must be a Map or string-keyed object');
    const objectMode = schema === null
      ? entries.every(([key]) => typeof key === 'string')
      : schema.keySchema!.type === 'string';
    if (objectMode) {
      return new JsonFields(entries.map(([key, member]) => {
        const jsonKey = this.toJsonValue(schema?.keySchema ?? null, key);
        if (typeof jsonKey !== 'string') throw new ConnectDataError('JSON object map keys must encode as strings');
        return [jsonKey, this.toJsonValue(schema?.valueSchema ?? null, member)];
      }));
    }
    return entries.map(([key, member]) => [
      this.toJsonValue(schema?.keySchema ?? null, key),
      this.toJsonValue(schema?.valueSchema ?? null, member),
    ]);
  }

  private toConnectValue(schema: Schema | null, json: JsonValue, replaceNull: boolean): unknown {
    if (schema === null) return this.toConnectWithoutSchema(json);
    if (json === null) {
      if (schema.hasDefaultValue && schema.defaultValue !== null && replaceNull) {
        return cloneDefault(schema, schema.defaultValue);
      }
      if (schema.optional) return null;
      throw new ConnectDataError(`Invalid null value for required ${schema.type} schema`);
    }

    if (schema.name === DECIMAL_LOGICAL_NAME && schema.type === 'bytes' && json instanceof JsonNumber) {
      return decimalToBytes(json.value, decimalScale(schema));
    }

    let value: unknown;
    switch (schema.type) {
      case 'int8':
      case 'int16':
      case 'int32':
        value = Number(jsonInteger(json, schema.type));
        break;
      case 'int64':
        value = jsonInteger(json, schema.type);
        break;
      case 'float32':
      case 'float64':
        value = jsonNumber(json, schema.type);
        break;
      case 'boolean':
        if (typeof json !== 'boolean') throw new ConnectDataError(`${schema.type} data must be a boolean`);
        value = json;
        break;
      case 'string':
        if (typeof json !== 'string') throw new ConnectDataError('String data must be a string');
        value = json;
        break;
      case 'bytes':
        if (typeof json !== 'string' || !isBase64(json)) throw new ConnectDataError('Bytes data must be Base64 text');
        value = Buffer.from(json, 'base64');
        break;
      case 'array':
        if (!Array.isArray(json)) throw new ConnectDataError('Array data must be a JSON array');
        value = json.map((member) => this.toConnectValue(schema.valueSchema!, member, replaceNull));
        break;
      case 'map':
        value = this.mapToConnect(schema, json, replaceNull);
        break;
      case 'struct':
        value = this.structToConnect(schema, json, replaceNull);
        break;
    }
    schema.validate(value);
    return value;
  }

  private toConnectWithoutSchema(json: JsonValue): unknown {
    if (json === null || typeof json === 'string' || typeof json === 'boolean') return json;
    if (json instanceof JsonNumber) {
      if (json.isInteger) return assertInt64(jsonInteger(json, 'integer'));
      return Number(json.value);
    }
    if (Array.isArray(json)) return json.map((member) => this.toConnectWithoutSchema(member));
    return Object.fromEntries(Object.entries(json).map(([key, member]) => [key, this.toConnectWithoutSchema(member)]));
  }

  private mapToConnect(schema: Schema, json: JsonValue, replaceNull: boolean): unknown {
    const keySchema = schema.keySchema!;
    const valueSchema = schema.valueSchema!;
    if (keySchema.type === 'string') {
      if (!isRecord(json)) throw new ConnectDataError('String-keyed map data must be a JSON object');
      const result: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
      for (const [key, member] of Object.entries(json)) {
        result[key] = this.toConnectValue(valueSchema, member as JsonValue, replaceNull);
      }
      return result;
    }
    if (!Array.isArray(json)) throw new ConnectDataError('Non-string-keyed map data must be an array of pairs');
    const result = new Map<unknown, unknown>();
    json.forEach((pair, index) => {
      if (!Array.isArray(pair) || pair.length !== 2) {
        throw new ConnectDataError(`Map entry ${index} must be a two-element array`);
      }
      result.set(
        this.toConnectValue(keySchema, pair[0] as JsonValue, replaceNull),
        this.toConnectValue(valueSchema, pair[1] as JsonValue, replaceNull),
      );
    });
    return result;
  }

  private structToConnect(schema: Schema, json: JsonValue, replaceNull: boolean): Struct {
    if (!isRecord(json)) throw new ConnectDataError('Struct data must be a JSON object');
    const result = new Struct(schema);
    for (const field of schema.fields) {
      const member = Object.hasOwn(json, field.name) ? json[field.name] as JsonValue : null;
      result.put(field.name, this.toConnectValue(field.schema, member, replaceNull));
    }
    return result;
  }
}

const DECIMAL_LOGICAL_NAME = 'org.apache.kafka.connect.data.Decimal';

type JsonValue = null | boolean | number | string | JsonNumber | JsonValue[] | JsonObject;
interface JsonObject {
  [key: string]: unknown;
}

export class JsonNumber {
  readonly isInteger: boolean;

  constructor(readonly value: string) {
    this.isInteger = !/[.eE]/.test(value);
  }
}

class JsonParser {
  private index = 0;

  constructor(private readonly source: string) {}

  parse(): JsonValue {
    const value = this.readValue();
    this.skipWhitespace();
    if (this.index !== this.source.length) throw new SyntaxError('Unexpected text after JSON value');
    return value;
  }

  private readValue(): JsonValue {
    this.skipWhitespace();
    const token = this.source[this.index];
    if (token === '"') return this.readString();
    if (token === '{') return this.readObject();
    if (token === '[') return this.readArray();
    if (token === 't') return this.readLiteral('true', true);
    if (token === 'f') return this.readLiteral('false', false);
    if (token === 'n') return this.readLiteral('null', null);
    return this.readNumber();
  }

  private readObject(): JsonObject {
    this.index++;
    this.skipWhitespace();
    const result: JsonObject = Object.create(null) as JsonObject;
    if (this.source[this.index] === '}') {
      this.index++;
      return result;
    }
    while (true) {
      this.skipWhitespace();
      if (this.source[this.index] !== '"') throw new SyntaxError('Object key must be a string');
      const key = this.readString();
      this.skipWhitespace();
      if (this.source[this.index] !== ':') throw new SyntaxError('Expected colon after object key');
      this.index++;
      result[key] = this.readValue();
      this.skipWhitespace();
      const delimiter = this.source[this.index++];
      if (delimiter === '}') return result;
      if (delimiter !== ',') throw new SyntaxError('Expected comma or closing brace');
    }
  }

  private readArray(): JsonValue[] {
    this.index++;
    this.skipWhitespace();
    const result: JsonValue[] = [];
    if (this.source[this.index] === ']') {
      this.index++;
      return result;
    }
    while (true) {
      result.push(this.readValue());
      this.skipWhitespace();
      const delimiter = this.source[this.index++];
      if (delimiter === ']') return result;
      if (delimiter !== ',') throw new SyntaxError('Expected comma or closing bracket');
    }
  }

  private readString(): string {
    const start = this.index++;
    while (this.index < this.source.length) {
      const character = this.source[this.index++];
      if (character === '"') return JSON.parse(this.source.slice(start, this.index)) as string;
      if (character === '\\') this.index++;
      else if (character !== undefined && character < ' ') throw new SyntaxError('Unescaped control character in string');
    }
    throw new SyntaxError('Unterminated string');
  }

  private readNumber(): JsonNumber {
    const match = /^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?/.exec(this.source.slice(this.index));
    if (match === null) throw new SyntaxError('Expected JSON value');
    this.index += match[0].length;
    return new JsonNumber(match[0]);
  }

  private readLiteral<T extends null | boolean>(literal: string, value: T): T {
    if (!this.source.startsWith(literal, this.index)) throw new SyntaxError(`Expected ${literal}`);
    this.index += literal.length;
    return value;
  }

  private skipWhitespace(): void {
    while ([' ', '\t', '\n', '\r'].includes(this.source[this.index] ?? '')) this.index++;
  }
}

/** An object whose members keep their order even when a name looks like an array index. */
class JsonFields {
  constructor(readonly entries: readonly (readonly [string, unknown])[]) {}
}

function writeJson(value: unknown, quote: (text: string) => string): string {
  if (typeof value === 'string') return quote(value);
  if (typeof value === 'number') return Number.isFinite(value) ? String(value) : 'null';
  if (typeof value === 'bigint' || typeof value === 'boolean') return value.toString();
  if (typeof value !== 'object' || value === null) return 'null';
  if (value instanceof JsonNumber) return value.value;
  if (value instanceof Uint8Array) return quote(Buffer.from(value).toString('base64'));
  if (value instanceof Date) return quote(value.toISOString());
  if (Array.isArray(value)) return `[${value.map((member) => writeJson(member, quote)).join(',')}]`;
  if (value instanceof Map) {
    return `[${[...value].map(([key, member]) => `[${writeJson(key, quote)},${writeJson(member, quote)}]`).join(',')}]`;
  }
  const entries = value instanceof JsonFields
    ? value.entries
    : value instanceof Struct ? value.entries() : Object.entries(value);
  const members = entries
    .filter(([, member]) => member !== undefined)
    .map(([name, member]) => `${quote(name)}:${writeJson(member, quote)}`);
  return `{${members.join(',')}}`;
}

// Kafka's JsonSerializer writes control characters with uppercase hex and surrogates as escapes. Message
// keys are hashed and compacted by their bytes, so the converter has to produce the same text.
function quoteLikeJackson(text: string): string {
  const quoted = JSON.stringify(text);
  if (!/[\u0000-\u001f\ud800-\udfff]/.test(text)) return quoted;
  return quoted.replace(/\\(?:u([0-9a-f]{4})|.)|[\ud800-\udfff]/g, (match, hex: string | undefined) => {
    if (hex !== undefined) return `\\u${hex.toUpperCase()}`;
    return match.length === 1 ? `\\u${match.charCodeAt(0).toString(16).toUpperCase()}` : match;
  });
}

function jsonFloat(value: number, type: 'float32' | 'float64'): JsonNumber | string {
  const number = type === 'float32' ? Math.fround(value) : value;
  return Number.isFinite(number) ? new JsonNumber(javaFloatText(number, type)) : String(number);
}

// Matches Float.toString and Double.toString.
export function javaFloatText(number: number, type: 'float32' | 'float64'): string {
  if (!Number.isFinite(number)) return String(number);
  if (number === 0) return Object.is(number, -0) ? '-0.0' : '0.0';
  const [mantissa, exponentText] = (type === 'float32' ? shortestFloat32(number) : shortestFloat64(number)).split('e');
  const sign = number < 0 ? '-' : '';
  const digits = mantissa!.replace('-', '').replace('.', '');
  const exponent = Number(exponentText);
  if (exponent < -3 || exponent >= 7) return `${sign}${digits[0]!}.${digits.slice(1) || '0'}E${exponent}`;
  if (exponent < 0) return `${sign}0.${'0'.repeat(-exponent - 1)}${trimZeros(digits)}`;
  const whole = digits.slice(0, exponent + 1).padEnd(exponent + 1, '0');
  return `${sign}${whole}.${digits.slice(exponent + 1) || '0'}`;
}

function trimZeros(digits: string): string {
  return digits.replace(/(?<=.)0+$/, '');
}

function shortestFloat64(value: number): string {
  const shortest = value.toExponential();
  return shortest.includes('.') ? shortest : value.toExponential(1);
}

function shortestFloat32(value: number): string {
  for (let digits = 1; digits < 9; digits++) {
    const nearest = nearestDecimal(value, digits);
    if (Math.fround(Number(nearest)) === value) return nearest;
  }
  return value.toExponential(8);
}

// Like toExponential, except that a value halfway between two decimals goes to the even digit.
function nearestDecimal(value: number, fractionDigits: number): string {
  const exact = value.toExponential(100);
  const end = exact.indexOf('.') + 1 + fractionDigits;
  const isTie = /^50*e/.test(exact.slice(end));
  if (!isTie || Number(exact[end - 1]) % 2 !== 0) return value.toExponential(fractionDigits);
  return exact.slice(0, end) + exact.slice(exact.indexOf('e'));
}

function isBase64(text: string): boolean {
  return /^[A-Za-z0-9+/]*={0,2}$/.test(text) && text.replace(/=+$/, '').length % 4 !== 1;
}

/** Reads a small integer from schemaless Connect JSON, where every integer decodes to a bigint. */
export function connectJsonInteger(value: unknown): number | null {
  const number = typeof value === 'bigint' ? Number(value) : value;
  return typeof number === 'number' && Number.isSafeInteger(number) && number >= 0 ? number : null;
}

export function parseConnectJson(value: Uint8Array): unknown {
  try {
    return new JsonParser(Buffer.from(value).toString('utf8')).parse();
  } catch (error) {
    throw new ConnectDataError('Input is not valid JSON', { cause: error });
  }
}

export function stringifyConnectJson(value: unknown): string {
  return writeJson(value, JSON.stringify);
}

function readBoolean(value: unknown, fallback: boolean, name: string): boolean {
  if (value === undefined) return fallback;
  if (typeof value === 'boolean') return value;
  if (typeof value === 'string') {
    if (value.toLowerCase() === 'true') return true;
    if (value.toLowerCase() === 'false') return false;
  }
  throw new ConnectDataError(`${name} must be true or false`);
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value) &&
    !(value instanceof Uint8Array) && !(value instanceof Date) && !(value instanceof Map) && !(value instanceof Struct);
}

function isPrimitiveSchemaType(value: string): value is Exclude<Schema['type'], 'array' | 'map' | 'struct'> {
  return ['int8', 'int16', 'int32', 'int64', 'float32', 'float64', 'boolean', 'string', 'bytes'].includes(value);
}

function jsonInteger(value: unknown, name: string): bigint {
  if (value instanceof JsonNumber && value.isInteger) return BigInt(value.value);
  if (typeof value === 'bigint') return value;
  if (typeof value === 'number' && Number.isSafeInteger(value)) return BigInt(value);
  throw new ConnectDataError(`${name} must be an integer`);
}

function jsonNumber(value: unknown, name: string): number {
  if (value === 'NaN' || value === 'Infinity' || value === '-Infinity') return Number(value);
  if (value instanceof JsonNumber) {
    const number = Number(value.value);
    if (!Number.isFinite(number)) throw new ConnectDataError(`${name} is outside the supported number range`);
    return number;
  }
  if (typeof value === 'number' && Number.isFinite(value)) return value;
  if (typeof value === 'bigint') return Number(value);
  throw new ConnectDataError(`${name} must be a number`);
}

function assertInt64(value: bigint): bigint {
  if (value < -(1n << 63n) || value > (1n << 63n) - 1n) {
    throw new ConnectDataError('Integer value must be within the signed 64-bit range');
  }
  return value;
}

export function decimalScale(schema: Schema): number {
  const value = schema.parameters['scale'] ?? '0';
  if (!/^-?\d+$/.test(value)) throw new ConnectDataError('Decimal schema scale must be an integer');
  const scale = Number(value);
  if (!Number.isSafeInteger(scale)) throw new ConnectDataError('Decimal schema scale must be a safe integer');
  return scale;
}

function decimalToBytes(value: string, targetScale: number): Uint8Array {
  const match = /^([+-]?)(\d+)(?:\.(\d*))?(?:[eE]([+-]?\d+))?$/.exec(value);
  if (match === null) throw new ConnectDataError('Decimal value is not a valid JSON number');
  const sign = match[1] === '-' ? -1n : 1n;
  const fraction = match[3] ?? '';
  const exponent = Number(match[4] ?? '0');
  if (!Number.isSafeInteger(exponent)) throw new ConnectDataError('Decimal exponent is outside the supported range');
  let unscaled = BigInt(`${match[2]}${fraction}`) * sign;
  const actualScale = fraction.length - exponent;
  if (actualScale < targetScale) {
    unscaled *= 10n ** BigInt(targetScale - actualScale);
  } else if (actualScale > targetScale) {
    const divisor = 10n ** BigInt(actualScale - targetScale);
    if (unscaled % divisor !== 0n) throw new ConnectDataError('Decimal value exceeds the schema scale');
    unscaled /= divisor;
  }
  return bigIntToBytes(unscaled);
}

// Matches BigDecimal.toString, which switches to scientific notation for small and negative-scale values.
export function decimalFromBytes(bytes: Uint8Array, scale: number): string {
  const unscaled = bytesToBigInt(bytes);
  const sign = unscaled < 0n ? '-' : '';
  const digits = (unscaled < 0n ? -unscaled : unscaled).toString();
  if (scale === 0) return `${sign}${digits}`;
  const exponent = digits.length - 1 - scale;
  if (scale < 0 || exponent < -6) {
    const fraction = digits.length === 1 ? '' : `.${digits.slice(1)}`;
    return `${sign}${digits[0]!}${fraction}${exponent === 0 ? '' : `E${exponent > 0 ? '+' : ''}${exponent}`}`;
  }
  const padded = digits.padStart(scale + 1, '0');
  return `${sign}${padded.slice(0, -scale)}.${padded.slice(-scale)}`;
}

function bigIntToBytes(value: bigint): Uint8Array {
  let length = 1;
  while (value < -(1n << BigInt(length * 8 - 1)) || value >= (1n << BigInt(length * 8 - 1))) length++;
  const bits = BigInt(length * 8);
  let encoded = value < 0n ? (1n << bits) + value : value;
  const bytes = Buffer.alloc(length);
  for (let index = length - 1; index >= 0; index--) {
    bytes[index] = Number(encoded & 0xffn);
    encoded >>= 8n;
  }
  return bytes;
}

function bytesToBigInt(bytes: Uint8Array): bigint {
  if (bytes.length === 0) return 0n;
  let value = 0n;
  for (const byte of bytes) value = (value << 8n) | BigInt(byte);
  const bits = BigInt(bytes.length * 8);
  if ((bytes[0]! & 0x80) !== 0) value -= 1n << bits;
  return value;
}

function sameSchemaShape(left: Schema, right: Schema): boolean {
  if (left.type !== right.type || left.name !== right.name || left.version !== right.version ||
    left.doc !== right.doc || left.optional !== right.optional ||
    !sameParameters(left.parameters, right.parameters) || left.fields.length !== right.fields.length) return false;
  if (!sameSchemaShapeOptional(left.keySchema, right.keySchema) ||
    !sameSchemaShapeOptional(left.valueSchema, right.valueSchema)) return false;
  return left.fields.every((field, index) => {
    const other = right.fields[index];
    return other !== undefined && field.name === other.name && sameSchemaShape(field.schema, other.schema);
  });
}

function sameSchemaShapeOptional(left: Schema | undefined, right: Schema | undefined): boolean {
  return left === undefined ? right === undefined : right !== undefined && sameSchemaShape(left, right);
}

function sameParameters(left: Readonly<Record<string, string>>, right: Readonly<Record<string, string>>): boolean {
  const entries = Object.entries(left);
  return entries.length === Object.keys(right).length && entries.every(([key, value]) => right[key] === value);
}

function cloneDefault(schema: Schema, value: unknown): unknown {
  if (schema.type === 'struct' && value instanceof Struct && !schema.equals(value.schema) &&
    sameSchemaShape(schema, value.schema)) {
    const result = new Struct(schema);
    for (const field of schema.fields) {
      if (value.has(field.name)) result.put(field.name, value.get(field.name));
    }
    return result;
  }
  return value;
}

function rebindStruct(value: Struct, schema: Schema): Struct {
  const result = new Struct(schema);
  for (const field of schema.fields) {
    if (value.has(field.name)) result.put(field.name, value.get(field.name));
  }
  return result;
}
