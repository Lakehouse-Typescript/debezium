/// <reference lib="esnext.disposable" preserve="true" />
import { createRequire } from 'node:module';
import type { Type as AvroType } from 'avsc';
import { ConnectDataError, RetriableConnectError, Schema, Struct, type SchemaOptions } from './data.js';
import { avroLogicalType, connectLogicalType } from './avro/logical.js';
import { stringifyConnectJson, type Converter, type SchemaAndValue } from './converter.js';
import type { RecordHeader } from './record.js';

const avsc = createRequire(import.meta.url)('avsc') as typeof import('avsc');
const { Type, types } = avsc;

type AvroSchema = string | readonly AvroSchema[] | Record<string, unknown>;
type AvroObject = Record<string, unknown>;

interface RegistrySchemaResponse {
  readonly id?: unknown;
  readonly schema?: unknown;
  readonly schemaType?: unknown;
}

const BIGINT_LONG_TYPE = types.LongType.__with({
  fromBuffer: (buffer: Buffer) => buffer.readBigInt64LE(),
  toBuffer: (value: unknown) => {
    const integer = toBigInt(value, 'Avro long');
    const buffer = Buffer.alloc(8);
    buffer.writeBigInt64LE(integer);
    return buffer;
  },
  fromJSON: (value: unknown) => toBigInt(value, 'Avro long'),
  toJSON: (value: unknown) => toBigInt(value, 'Avro long').toString(),
  isValid: (value: unknown) => {
    if (typeof value === 'bigint') return value >= MIN_INT64 && value <= MAX_INT64;
    return typeof value === 'number' && Number.isSafeInteger(value);
  },
  compare: (left: unknown, right: unknown) => {
    const first = toBigInt(left, 'Avro long');
    const second = toBigInt(right, 'Avro long');
    return first === second ? 0 : first < second ? -1 : 1;
  },
});

const MIN_INT64 = -(1n << 63n);
const MAX_INT64 = (1n << 63n) - 1n;
const DEFAULT_REQUEST_TIMEOUT_MS = 30_000;

interface AvroCodec {
  readonly avroSchema: AvroSchema;
  readonly schemaText: string;
  readonly avroType: AvroType;
}

interface AvroReader {
  readonly avroType: AvroType;
  readonly expanded: AvroSchema;
  readonly schema: Schema;
}

function remember<K, V>(cache: Map<K, V>, key: K, value: V): V {
  if (cache.size >= 128) {
    cache.delete(cache.keys().next().value!);
  }
  cache.set(key, value);
  return value;
}

// Schema containers are frozen, but a caller can still update a byte, array, map or struct default.
function hasMutableDefault(schema: Schema): boolean {
  return (schema.defaultValue !== null && typeof schema.defaultValue === 'object') ||
    (schema.keySchema !== undefined && hasMutableDefault(schema.keySchema)) ||
    (schema.valueSchema !== undefined && hasMutableDefault(schema.valueSchema)) ||
    schema.fields.some(field => hasMutableDefault(field.schema));
}

class AvroCodecs {
  private readonly writers = new WeakMap<Schema, AvroCodec>();
  private readonly compiled = new Map<string, AvroCodec>();
  private readonly readers = new Map<AvroSchema, AvroReader>();

  writer(schema: Schema | null, value: unknown): AvroCodec {
    const cached = schema && this.writers.get(schema);
    if (cached) { return cached; }
    const avroSchema = schema === null ? inferAvroSchema(value) : avroSchemaFromConnect(schema);
    const schemaText = stringifyConnectJson(avroSchema);
    const codec = this.compiled.get(schemaText) ?? remember(this.compiled, schemaText, {
      avroSchema, schemaText, avroType: createAvroType(avroSchema),
    });
    if (schema && !hasMutableDefault(schema)) {
      this.writers.set(schema, codec);
    }
    return codec;
  }

  reader(avroSchema: AvroSchema): AvroReader {
    const cached = this.readers.get(avroSchema);
    if (cached) { return cached; }
    const avroType = createAvroType(avroSchema);
    const expanded = expandAvroNames(avroSchema);
    const schema = connectSchemaFromAvro(expanded);
    const reader = { avroType, expanded, schema };
    return hasMutableDefault(schema) ? reader : remember(this.readers, avroSchema, reader);
  }
}

/** Serializes Connect data with Avro and Confluent-compatible Schema Registry framing. */
export class AvroConverter implements Converter {
  private registry: ConfluentSchemaRegistryClient | undefined;
  private codecs = new AvroCodecs();
  private isKey = false;
  private autoRegisterSchemas = true;
  private normalizeSchemas = false;
  private legacyBytesFraming = false;
  private subjectNameStrategy: 'topic' | 'record' | 'topic-record' = 'topic';
  private closed = false;

  configure(config: Readonly<Record<string, unknown>>, isKey: boolean): void {
    this.close();
    this.closed = false;
    this.isKey = isKey;
    this.autoRegisterSchemas = readBoolean(config['auto.register.schemas'], true, 'auto.register.schemas');
    this.normalizeSchemas = readBoolean(config['normalize.schemas'], false, 'normalize.schemas');
    this.legacyBytesFraming = readBoolean(config['legacy.bytes.framing'], false, 'legacy.bytes.framing');
    this.subjectNameStrategy = subjectStrategy(config['subject.name.strategy']);
    this.registry = new ConfluentSchemaRegistryClient(config);
  }

  fromConnectData(_topic: string, _schema: Schema | null, value: unknown, _headers?: readonly RecordHeader[]): Uint8Array | null {
    if (value === null) return null;
    throw new ConnectDataError('Avro registry serialization is asynchronous; use fromConnectDataAsync');
  }

  async fromConnectDataAsync(
    topic: string,
    schema: Schema | null,
    value: unknown,
    _headers?: readonly RecordHeader[],
  ): Promise<Uint8Array | null> {
    if (this.closed) throw new ConnectDataError('Avro converter is closed');
    if (value === null) return null;
    const { avroSchema, schemaText, avroType } = this.codecs.writer(schema, value);
    const encodedValue = schema === null ? value : avroValueFromConnect(schema, value);
    let datum: Buffer;
    try {
      if (!this.legacyBytesFraming && isRootBytes(avroSchema)) {
        datum = schema === null ? Buffer.from(value as Uint8Array) : encodedValue as Buffer;
      } else {
        datum = avroType.toBuffer(encodedValue);
      }
    } catch (error) {
      throw new ConnectDataError('Could not encode the Connect value as Avro', { cause: error });
    }
    const subject = subjectFor(topic, schema, avroSchema, this.isKey, this.subjectNameStrategy);
    const schemaId = await this.requireRegistry().registerSchema(subject, schemaText, {
      autoRegister: this.autoRegisterSchemas,
      normalize: this.normalizeSchemas,
    });
    const result = Buffer.allocUnsafe(5 + datum.length);
    result[0] = 0;
    result.writeUInt32BE(schemaId, 1);
    datum.copy(result, 5);
    return result;
  }

  toConnectData(_topic: string, value: Uint8Array | null): SchemaAndValue {
    if (value === null) return Object.freeze({ schema: null, value: null });
    throw new ConnectDataError('Avro registry deserialization is asynchronous; use toConnectDataAsync');
  }

  async toConnectDataAsync(topic: string, value: Uint8Array | null): Promise<SchemaAndValue> {
    if (this.closed) throw new ConnectDataError('Avro converter is closed');
    if (value === null) return Object.freeze({ schema: null, value: null });
    const bytes = Buffer.from(value);
    if (bytes.length < 5 || bytes[0] !== 0) {
      throw new ConnectDataError(`Avro record on ${topic} does not have a Confluent schema ID prefix`);
    }
    const schemaId = bytes.readUInt32BE(1);
    const legacyBytesFraming = this.legacyBytesFraming;
    const codecs = this.codecs;
    const avroSchema = await this.requireRegistry().schemaById(schemaId);
    try {
      const { avroType, expanded, schema } = codecs.reader(avroSchema);
      const payload = bytes.subarray(5);
      const decoded = !legacyBytesFraming && isRootBytes(avroSchema) ? payload : avroType.fromBuffer(payload);
      return Object.freeze({ schema, value: connectValueFromAvro(expanded, schema, decoded) });
    } catch (error) {
      if (error instanceof ConnectDataError) throw error;
      throw new ConnectDataError(`Could not decode Avro data for Schema Registry ID ${schemaId}`, { cause: error });
    }
  }

  close(): void {
    this.registry?.close();
    this.registry = undefined;
    this.codecs = new AvroCodecs();
    this.closed = true;
  }

  [Symbol.dispose](): void {
    this.close();
  }

  private requireRegistry(): ConfluentSchemaRegistryClient {
    const registry = this.registry;
    if (registry === undefined || this.closed) throw new ConnectDataError('Avro converter is not configured');
    return registry;
  }
}

class ConfluentSchemaRegistryClient {
  private readonly urls: readonly URL[];
  private readonly authorization: string | undefined;
  private readonly requestTimeoutMs: number;
  private readonly schemaIds = new Map<string, number>();
  private readonly schemas = new Map<number, AvroSchema>();

  constructor(config: Readonly<Record<string, unknown>>) {
    this.urls = registryUrls(config);
    const bearerToken = optionalString(config['bearer.auth.token'], 'bearer.auth.token');
    const userInfo = optionalString(config['basic.auth.user.info'], 'basic.auth.user.info');
    if (bearerToken !== undefined && userInfo !== undefined) {
      throw new ConnectDataError('Configure either bearer.auth.token or basic.auth.user.info for Schema Registry access');
    }
    this.authorization = bearerToken === undefined
      ? userInfo === undefined ? undefined : `Basic ${Buffer.from(userInfo).toString('base64')}`
      : `Bearer ${bearerToken}`;
    this.requestTimeoutMs = readPositiveInteger(
      config['request.timeout.ms'], DEFAULT_REQUEST_TIMEOUT_MS, 'request.timeout.ms',
    );
  }

  async registerSchema(
    subject: string,
    schema: string,
    options: { readonly autoRegister: boolean; readonly normalize: boolean },
  ): Promise<number> {
    const cacheKey = `${subject}\n${schema}`;
    const cached = this.schemaIds.get(cacheKey);
    if (cached !== undefined) return cached;
    const endpoint = options.autoRegister
      ? `/subjects/${encodeURIComponent(subject)}/versions`
      : `/subjects/${encodeURIComponent(subject)}`;
    const query = options.normalize ? '?normalize=true' : '';
    const response = await this.request<RegistrySchemaResponse>(`${endpoint}${query}`, {
      method: 'POST',
      headers: { 'content-type': 'application/vnd.schemaregistry.v1+json' },
      body: JSON.stringify({ schemaType: 'AVRO', schema }),
    });
    const id = readSchemaId(response.id);
    this.schemaIds.set(cacheKey, id);
    this.schemas.set(id, JSON.parse(schema) as AvroSchema);
    return id;
  }

  async schemaById(id: number): Promise<AvroSchema> {
    const cached = this.schemas.get(id);
    if (cached !== undefined) return cached;
    const response = await this.request<RegistrySchemaResponse>(`/schemas/ids/${id}`);
    if (response.schemaType !== undefined && response.schemaType !== 'AVRO') {
      throw new ConnectDataError(`Schema Registry ID ${id} uses ${String(response.schemaType)}, not AVRO`);
    }
    if (typeof response.schema !== 'string') {
      throw new ConnectDataError(`Schema Registry ID ${id} did not return an Avro schema`);
    }
    let schema: unknown;
    try {
      schema = JSON.parse(response.schema) as unknown;
    } catch (error) {
      throw new ConnectDataError(`Schema Registry ID ${id} contains invalid Avro JSON`, { cause: error });
    }
    if (!isAvroSchema(schema)) throw new ConnectDataError(`Schema Registry ID ${id} contains an invalid Avro schema`);
    this.schemas.set(id, schema);
    return schema;
  }

  close(): void {
    this.schemaIds.clear();
    this.schemas.clear();
  }

  private async request<T>(path: string, init: RequestInit = {}): Promise<T> {
    const errors: unknown[] = [];
    for (const baseUrl of this.urls) {
      const url = new URL(path.replace(/^\//, ''), ensureTrailingSlash(baseUrl));
      const headers = new Headers(init.headers);
      headers.set('accept', 'application/vnd.schemaregistry.v1+json, application/json');
      if (this.authorization !== undefined) headers.set('authorization', this.authorization);
      let response: Response;
      try {
        response = await fetch(url, {
          ...init,
          headers,
          signal: AbortSignal.timeout(this.requestTimeoutMs),
        });
      } catch (error) {
        errors.push(error);
        continue;
      }
      const body = await response.text();
      if (!response.ok) {
        const description = registryError(body);
        if (response.status >= 500 || response.status === 429) {
          errors.push(new ConnectDataError(`Schema Registry ${url} returned HTTP ${response.status}: ${description}`));
          continue;
        }
        throw new ConnectDataError(`Schema Registry ${url} returned HTTP ${response.status}: ${description}`);
      }
      if (body.length === 0) return undefined as T;
      try {
        return JSON.parse(body) as T;
      } catch (error) {
        throw new ConnectDataError(`Schema Registry ${url} returned invalid JSON`, { cause: error });
      }
    }
    throw new RetriableConnectError('Could not reach a configured Schema Registry URL', {
      cause: errors.length === 1 ? errors[0] : new AggregateError(errors),
    });
  }
}

// Only a root BYTES schema skips the Avro length. A union still carries its branch and datum.
function isRootBytes(schema: AvroSchema): boolean {
  return schema === 'bytes' || (isRecord(schema) && schema['type'] === 'bytes');
}

function avroSchemaFromConnect(
  schema: Schema,
  state = { nextName: 0, names: new Map<string, Schema>() },
): AvroSchema {
  let base: AvroSchema;
  switch (schema.type) {
    case 'int8':
    case 'int16':
    case 'int32':
      base = annotate({ type: 'int', ...avroLogicalType(schema) }, schema);
      break;
    case 'int64':
      base = annotate({ type: 'long', ...avroLogicalType(schema) }, schema);
      break;
    case 'float32':
      base = annotate({ type: 'float' }, schema);
      break;
    case 'float64':
      base = annotate({ type: 'double' }, schema);
      break;
    case 'boolean':
      base = annotate({ type: 'boolean' }, schema);
      break;
    case 'string':
      base = annotate({ type: 'string' }, schema);
      break;
    case 'bytes':
      base = annotate({ type: 'bytes', ...avroLogicalType(schema) }, schema);
      break;
    case 'array':
      base = annotate({ type: 'array', items: avroSchemaFromConnect(schema.valueSchema!, state) }, schema);
      break;
    case 'map': {
      const keySchema = schema.keySchema!;
      const valueSchema = avroSchemaFromConnect(schema.valueSchema!, state);
      const storedKeySchema = () => JSON.stringify(avroSchemaFromConnect(keySchema));
      if (keySchema.type === 'string' && !keySchema.optional && !keySchema.hasDefaultValue) {
        base = annotate({ type: 'map', values: valueSchema }, schema, {
          'connect.map.key.schema': storedKeySchema(),
        });
      } else {
        const entryName = `ConnectMapEntry${state.nextName++}`;
        base = annotate({
          type: 'array',
          items: {
            type: 'record',
            name: entryName,
            fields: [
              { name: 'key', type: avroSchemaFromConnect(keySchema, state) },
              { name: 'value', type: valueSchema },
            ],
          },
        }, schema, { 'connect.map.key.schema': storedKeySchema() });
      }
      break;
    }
    case 'struct': {
      const fullName = schema.name ?? `ConnectRecord${state.nextName++}`;
      const { name, namespace } = splitAvroName(fullName);
      const previous = state.names.get(fullName);
      if (previous !== undefined) {
        if (!previous.withOptional(false).equals(schema.withOptional(false))) {
          throw new ConnectDataError(`Conflicting Avro record definitions for ${fullName}`);
        }
        base = fullName;
        break;
      }
      state.names.set(fullName, schema);
      base = annotate({
        type: 'record',
        name,
        ...(namespace === undefined ? {} : { namespace }),
        fields: schema.fields.map((field) => {
          const defaultValue = avroDefault(field.schema, hasNonNullDefault(field.schema) ? field.schema.defaultValue : null);
          return {
            name: field.name,
            type: avroSchemaFromConnect(field.schema, state),
            ...(defaultValue === undefined ? {} : { default: defaultValue }),
          };
        }),
      }, schema);
      break;
    }
  }
  if (!schema.optional) return base;
  // An Avro default has to match the first branch of its union.
  return hasNonNullDefault(schema) ? [base, 'null'] : ['null', base];
}

function hasNonNullDefault(schema: Schema): boolean {
  return schema.hasDefaultValue && schema.defaultValue !== null;
}

/** Returns the Avro JSON form of a default, or undefined when Avro cannot express it. */
function avroDefault(schema: Schema, value: unknown): unknown {
  if (value === null) return schema.optional && !hasNonNullDefault(schema) ? null : undefined;
  if (schema.optional && !hasNonNullDefault(schema)) return undefined;
  switch (schema.type) {
    case 'int64': return toBigInt(value, 'Connect default');
    case 'float32':
    case 'float64': return Number.isFinite(value) ? value : undefined;
    case 'bytes': return Buffer.from(value as Uint8Array).toString('latin1');
    case 'array': {
      const members = (value as readonly unknown[]).map((member) => avroDefault(schema.valueSchema!, member));
      return members.includes(undefined) ? undefined : members;
    }
    case 'map': {
      const members = value instanceof Map ? [...value.entries()] : Object.entries(value as Record<string, unknown>);
      return members.length > 0
        ? undefined
        : schema.keySchema!.type === 'string' && !schema.keySchema!.optional && !schema.keySchema!.hasDefaultValue ? {} : [];
    }
    case 'struct': {
      const struct = value as Struct;
      const members = schema.fields.map((field) => [
        field.name,
        avroDefault(field.schema, struct.has(field.name)
          ? struct.get(field.name)
          : hasNonNullDefault(field.schema) ? field.schema.defaultValue : null),
      ] as const);
      return members.some(([, member]) => member === undefined) ? undefined : Object.fromEntries(members);
    }
    default: return value;
  }
}

function expandAvroNames(schema: AvroSchema): AvroSchema {
  const names = new Map<string, AvroObject>();
  function expand(current: AvroSchema, namespace: string, active: ReadonlySet<string>): AvroSchema {
    if (isAvroUnion(current)) return current.map((branch) => expand(branch, namespace, active));
    if (typeof current === 'string') {
      const qualified = current.includes('.') || !namespace ? current : `${namespace}.${current}`;
      const definition = names.get(qualified) ?? names.get(current);
      if (definition === undefined) return current;
      if (active.has(qualified)) throw new ConnectDataError(`Recursive Avro record ${qualified} cannot be represented as a Connect schema`);
      return expand(definition, namespace, active);
    }
    if (!isRecord(current)) return current;
    if (current['type'] === 'record' || current['type'] === 'fixed') {
      const rawName = stringProperty(current, 'name');
      if (rawName === undefined) return current;
      const declaredNamespace = stringProperty(current, 'namespace') ?? namespace;
      const fullName = rawName.includes('.') || !declaredNamespace ? rawName : `${declaredNamespace}.${rawName}`;
      const childNamespace = fullName.includes('.') ? fullName.slice(0, fullName.lastIndexOf('.')) : '';
      names.set(fullName, current);
      if (active.has(fullName)) throw new ConnectDataError(`Recursive Avro record ${fullName} cannot be represented as a Connect schema`);
      const next = new Set(active);
      next.add(fullName);
      if (!Array.isArray(current['fields'])) return current;
      return { ...current, fields: current['fields'].map((field: unknown) =>
        isRecord(field) && isAvroSchema(field['type'])
          ? { ...field, type: expand(field['type'], childNamespace, next) } : field) };
    }
    if (current['type'] === 'array' && isAvroSchema(current['items'])) {
      return { ...current, items: expand(current['items'], namespace, active) };
    }
    if (current['type'] === 'map' && isAvroSchema(current['values'])) {
      return { ...current, values: expand(current['values'], namespace, active) };
    }
    return current;
  }
  return expand(schema, '', new Set());
}

function annotate(base: AvroObject, schema: Schema, extra: Readonly<Record<string, unknown>> = {}): AvroObject {
  const result: AvroObject = {
    ...base,
    'connect.type': schema.type,
    'connect.optional': schema.optional,
    'connect.has.default': schema.hasDefaultValue,
    ...(schema.name === undefined ? {} : { 'connect.name': schema.name }),
    ...(schema.version === undefined ? {} : { 'connect.version': schema.version }),
    ...(schema.doc === undefined ? {} : { 'connect.doc': schema.doc }),
    ...(Object.keys(schema.parameters).length === 0 ? {} : { 'connect.parameters': schema.parameters }),
    ...(schema.hasDefaultValue ? { 'connect.default': encodeConnectDefault(schema, schema.defaultValue) } : {}),
    ...extra,
  };
  return result;
}

function inferAvroSchema(value: unknown): AvroSchema {
  if (value === null) return 'null';
  if (typeof value === 'string') return 'string';
  if (typeof value === 'boolean') return 'boolean';
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) throw new ConnectDataError('Avro numbers must be finite');
    return Number.isSafeInteger(value) ? 'long' : 'double';
  }
  if (typeof value === 'bigint') return 'long';
  if (value instanceof Uint8Array) return 'bytes';
  if (Array.isArray(value)) {
    if (value.length === 0) throw new ConnectDataError('Avro cannot infer an array schema from an empty array');
    const itemSchemas = value.map(inferAvroSchema);
    const first = JSON.stringify(itemSchemas[0]);
    if (itemSchemas.some((schema) => JSON.stringify(schema) !== first)) {
      throw new ConnectDataError('Avro cannot infer a single schema for heterogeneous arrays');
    }
    return { type: 'array', items: itemSchemas[0] };
  }
  if (isRecord(value)) {
    const fields = Object.entries(value).map(([field, member]) => ({ name: field, type: inferAvroSchema(member) }));
    return { type: 'record', name: 'ConnectRecord', fields };
  }
  throw new ConnectDataError(`Avro cannot infer a schema for ${typeof value}`);
}

// Defaults only matter to schema resolution, and avsc cannot read an int64 default beyond 2^53.
function withoutFieldDefaults(schema: AvroSchema): AvroSchema {
  if (isAvroUnion(schema)) return schema.map(withoutFieldDefaults);
  if (!isRecord(schema)) return schema;
  const result: AvroObject = { ...schema };
  if (isAvroSchema(schema['type'])) result['type'] = withoutFieldDefaults(schema['type']);
  if (isAvroSchema(schema['items'])) result['items'] = withoutFieldDefaults(schema['items']);
  if (isAvroSchema(schema['values'])) result['values'] = withoutFieldDefaults(schema['values']);
  if (Array.isArray(schema['fields'])) {
    result['fields'] = schema['fields'].map((field: unknown) => {
      if (!isRecord(field) || !isAvroSchema(field['type'])) return field;
      const { default: _default, ...definition } = field;
      return { ...definition, type: withoutFieldDefaults(field['type']) };
    });
  }
  return result;
}

function createAvroType(schema: AvroSchema): AvroType {
  try {
    return Type.forSchema(withoutFieldDefaults(schema) as never, {
      wrapUnions: false,
      typeHook: (candidate: unknown) => {
        if (candidate === 'long' || (isRecord(candidate) && candidate['type'] === 'long')) return BIGINT_LONG_TYPE;
        return undefined;
      },
    } as never);
  } catch (error) {
    throw new ConnectDataError('Could not create an Avro data type from the Connect schema', { cause: error });
  }
}

function avroValueFromConnect(schema: Schema, value: unknown): unknown {
  if (value === null) return null;
  schema.validate(value);
  switch (schema.type) {
    case 'int64': return toBigInt(value, 'Connect int64 value');
    case 'bytes': return Buffer.from(value as Uint8Array);
    case 'array': return (value as readonly unknown[]).map((member) => avroValueFromConnect(schema.valueSchema!, member));
    case 'map': {
      const entries = value instanceof Map ? [...value.entries()] : Object.entries(value as Record<string, unknown>);
      if (schema.keySchema!.type === 'string' && !schema.keySchema!.optional && !schema.keySchema!.hasDefaultValue) {
        return Object.fromEntries(entries.map(([key, member]) => [
          String(key), avroValueFromConnect(schema.valueSchema!, member),
        ]));
      }
      return entries.map(([key, member]) => ({
        key: avroValueFromConnect(schema.keySchema!, key),
        value: avroValueFromConnect(schema.valueSchema!, member),
      }));
    }
    case 'struct': {
      const struct = value as Struct;
      return Object.fromEntries(schema.fields.map((field) => [
        field.name,
        avroValueFromConnect(
          field.schema,
          struct.has(field.name)
            ? struct.get(field.name)
            : field.schema.hasDefaultValue ? field.schema.defaultValue : null,
        ),
      ]));
    }
    default: return value;
  }
}

function connectSchemaFromAvro(schema: AvroSchema): Schema {
  if (isAvroUnion(schema)) {
    const nonNull = schema.filter((branch) => branch !== 'null');
    if (nonNull.length !== 1) throw new ConnectDataError('Avro union schema must contain one non-null branch');
    return withOptional(connectSchemaFromAvro(nonNull[0]!), true);
  }
  if (typeof schema === 'string') return primitiveSchema(schema, {});
  if (!isRecord(schema)) throw new ConnectDataError('Avro schema definition must be a string, object, or union');
  const name = stringProperty(schema, 'connect.name') ?? avroFullName(schema);
  const version = integerProperty(schema['connect.version']);
  const doc = stringProperty(schema, 'connect.doc') ?? stringProperty(schema, 'doc');
  const parameters = stringRecordProperty(schema['connect.parameters']);
  const options: SchemaOptions = {
    ...(name === undefined ? {} : { name }),
    ...(version === undefined ? {} : { version }),
    ...(doc === undefined ? {} : { doc }),
    ...(parameters === undefined ? {} : { parameters }),
    ...(schema['connect.optional'] === true ? { optional: true } : {}),
  };
  const connectType = stringProperty(schema, 'connect.type');
  const type = schema['type'];
  let result: Schema;
  if (connectType === 'map' && type === 'array') {
    const itemSchema = schema['items'];
    if (!isRecord(itemSchema) || itemSchema['type'] !== 'record' || !Array.isArray(itemSchema['fields'])) {
      throw new ConnectDataError('Avro Connect map schema must use key/value entry records');
    }
    const keySchema = parseStoredSchema(schema['connect.map.key.schema'])
      ?? connectSchemaFromAvro(readFieldSchema(itemSchema['fields'], 'key'));
    const valueSchema = connectSchemaFromAvro(readFieldSchema(itemSchema['fields'], 'value'));
    result = Schema.map(keySchema, valueSchema, options);
  } else if (type === 'record') {
    if (!Array.isArray(schema['fields'])) throw new ConnectDataError('Avro record schema fields must be an array');
    const fields = schema['fields'].map((field) => {
      if (!isRecord(field) || typeof field['name'] !== 'string' || !Object.hasOwn(field, 'type')) {
        throw new ConnectDataError('Avro record contains an invalid field');
      }
      return { name: field['name'], schema: connectSchemaFromAvro(field['type'] as AvroSchema) };
    });
    result = Schema.struct(fields, options);
  } else if (type === 'array') {
    if (!Object.hasOwn(schema, 'items')) throw new ConnectDataError('Avro array schema items are missing');
    result = Schema.array(connectSchemaFromAvro(schema['items'] as AvroSchema), options);
  } else if (type === 'map') {
    if (!Object.hasOwn(schema, 'values')) throw new ConnectDataError('Avro map schema values are missing');
    const keySchema = parseStoredSchema(schema['connect.map.key.schema']) ?? Schema.STRING_SCHEMA;
    result = Schema.map(keySchema, connectSchemaFromAvro(schema['values'] as AvroSchema), options);
  } else {
    result = primitiveSchema(String(type), schema, options);
  }
  if (schema['connect.has.default'] !== true) return result;
  const defaultValue = decodeConnectDefault(result, schema['connect.default']);
  return withDefaultValue(result, defaultValue);
}

function connectValueFromAvro(avroSchema: AvroSchema, connectSchema: Schema, value: unknown): unknown {
  if (value === null) return null;
  if (isAvroUnion(avroSchema)) {
    const nonNull = avroSchema.find((branch) => branch !== 'null');
    if (nonNull === undefined) throw new ConnectDataError('Avro union schema has no value branch');
    return connectValueFromAvro(nonNull, connectSchema, value);
  }
  if (connectSchema.type === 'bytes') return Buffer.from(value as Uint8Array);
  if (connectSchema.type === 'array') {
    return (value as readonly unknown[]).map((member) => connectValueFromAvro(
      isRecord(avroSchema) ? avroSchema['items'] as AvroSchema : 'null',
      connectSchema.valueSchema!,
      member,
    ));
  }
  if (connectSchema.type === 'map') {
    if (isRecord(avroSchema) && avroSchema['type'] === 'array') {
      const itemSchema = avroSchema['items'];
      if (!isRecord(itemSchema)) throw new ConnectDataError('Avro map entry schema is invalid');
      const keyAvro = readFieldSchema(itemSchema['fields'], 'key');
      const valueAvro = readFieldSchema(itemSchema['fields'], 'value');
      return new Map((value as readonly AvroObject[]).map((entry) => [
        connectValueFromAvro(keyAvro, connectSchema.keySchema!, entry['key']),
        connectValueFromAvro(valueAvro, connectSchema.valueSchema!, entry['value']),
      ]));
    }
    const valueAvro = isRecord(avroSchema) ? avroSchema['values'] as AvroSchema : 'null';
    const members = value as Record<string, unknown>;
    return new Map(Object.entries(members).map(([key, member]) => [
      key,
      connectValueFromAvro(valueAvro, connectSchema.valueSchema!, member),
    ]));
  }
  if (connectSchema.type === 'struct') {
    const struct = new Struct(connectSchema);
    const fields = isRecord(avroSchema) && Array.isArray(avroSchema['fields']) ? avroSchema['fields'] : [];
    for (const field of connectSchema.fields) {
      // connectSchemaFromAvro builds these fields in writer order.
      const encodedField = fields[field.index];
      if (!isRecord(encodedField)) { throw new ConnectDataError('Missing Avro field ' + field.name); }
      const avroFieldSchema = encodedField['type'] as AvroSchema;
      struct.put(field.name, connectValueFromAvro(avroFieldSchema, field.schema, (value as AvroObject)[field.name]));
    }
    return struct;
  }
  if (connectSchema.type === 'int64') return toBigInt(value, 'Avro int64 value');
  return value;
}

function primitiveSchema(type: string, definition: AvroObject, options: SchemaOptions = {}): Schema {
  const connectType = stringProperty(definition, 'connect.type');
  const typeMap: Readonly<Record<string, Schema['type']>> = {
    int: 'int32', long: 'int64', float: 'float32', double: 'float64', boolean: 'boolean', string: 'string',
    bytes: 'bytes', fixed: 'bytes',
  };
  if (definition['logicalType'] !== undefined &&
    (definition['connect.name'] === undefined || connectType === undefined)) {
    const logical = connectLogicalType(definition, options);
    if (logical) { return logical; }
  }
  if (connectType !== undefined && ['int8', 'int16', 'int32', 'int64', 'float32', 'float64', 'boolean', 'string', 'bytes'].includes(connectType)) {
    return Schema.primitive(connectType as Exclude<Schema['type'], 'array' | 'map' | 'struct'>, options);
  }
  if (type === 'null') return Schema.primitive('string', { ...options, optional: true });
  const connectSchemaType = typeMap[type];
  if (connectSchemaType === undefined || ['array', 'map', 'struct'].includes(connectSchemaType)) {
    throw new ConnectDataError(`Avro primitive type ${type} is not supported by Connect`);
  }
  return Schema.primitive(connectSchemaType as Exclude<Schema['type'], 'array' | 'map' | 'struct'>, options);
}

function withOptional(schema: Schema, optional: boolean): Schema {
  const options: SchemaOptions = {
    optional,
    ...(schema.name === undefined ? {} : { name: schema.name }),
    ...(schema.version === undefined ? {} : { version: schema.version }),
    ...(schema.doc === undefined ? {} : { doc: schema.doc }),
    parameters: schema.parameters,
    ...(schema.hasDefaultValue ? { defaultValue: schema.defaultValue } : {}),
  };
  switch (schema.type) {
    case 'array': return Schema.array(schema.valueSchema!, options);
    case 'map': return Schema.map(schema.keySchema!, schema.valueSchema!, options);
    case 'struct': return Schema.struct(schema.fields, options);
    default: return Schema.primitive(schema.type, options);
  }
}

function subjectFor(
  topic: string,
  connectSchema: Schema | null,
  avroSchema: AvroSchema,
  isKey: boolean,
  strategy: 'topic' | 'record' | 'topic-record',
): string {
  if (strategy === 'topic') return `${topic}-${isKey ? 'key' : 'value'}`;
  const name = connectSchema?.name ?? (isRecord(avroSchema) ? avroFullName(avroSchema) : undefined);
  if (name === undefined) throw new ConnectDataError(`${strategy} subject strategy requires a named Avro record`);
  return strategy === 'record' ? name : `${topic}-${name}`;
}

function subjectStrategy(value: unknown): 'topic' | 'record' | 'topic-record' {
  const strategy = value === undefined ? 'topic' : optionalString(value, 'subject.name.strategy');
  if (strategy === 'topic' || strategy === 'io.confluent.kafka.serializers.subject.TopicNameStrategy') return 'topic';
  if (strategy === 'record' || strategy === 'io.confluent.kafka.serializers.subject.RecordNameStrategy') return 'record';
  if (strategy === 'topic-record' || strategy === 'io.confluent.kafka.serializers.subject.TopicRecordNameStrategy') return 'topic-record';
  throw new ConnectDataError(`Avro subject.name.strategy ${strategy} is not supported`);
}

function registryUrls(config: Readonly<Record<string, unknown>>): readonly URL[] {
  const confluent = optionalString(config['schema.registry.url'], 'schema.registry.url');
  const apicurio = optionalString(config['apicurio.registry.url'], 'apicurio.registry.url');
  const configured = confluent ?? apicurio;
  if (configured === undefined) {
    throw new ConnectDataError('Avro converter requires schema.registry.url or apicurio.registry.url');
  }
  const urls = configured.split(',').map((entry) => entry.trim()).filter(Boolean).map((entry) => {
    let url: URL;
    try {
      url = new URL(entry);
    } catch (error) {
      throw new ConnectDataError(`Invalid Schema Registry URL ${entry}`, { cause: error });
    }
    if (url.protocol !== 'http:' && url.protocol !== 'https:') {
      throw new ConnectDataError(`Schema Registry URL ${entry} must use HTTP or HTTPS`);
    }
    if (confluent === undefined) url.pathname = apicurioCompatibilityPath(url.pathname);
    return url;
  });
  if (urls.length === 0) throw new ConnectDataError('Schema Registry URL list is empty');
  return Object.freeze(urls);
}

function apicurioCompatibilityPath(pathname: string): string {
  const registryApi = '/apis/registry/v3';
  const compatibilityApi = '/apis/ccompat/v7';
  const normalizedPath = pathname.replace(/\/+$/, '');
  const registryIndex = normalizedPath.indexOf(registryApi);
  if (registryIndex >= 0) return `${normalizedPath.slice(0, registryIndex)}${compatibilityApi}`;
  if (normalizedPath.endsWith(compatibilityApi)) return normalizedPath;
  return `${normalizedPath}${compatibilityApi}`;
}

function encodeConnectDefault(schema: Schema, value: unknown): unknown {
  if (value === null) return null;
  switch (schema.type) {
    case 'int64': return { '$connect.int64': toBigInt(value, 'Connect default').toString() };
    case 'bytes': return { '$connect.bytes': Buffer.from(value as Uint8Array).toString('base64') };
    case 'array': return (value as readonly unknown[]).map((member) => encodeConnectDefault(schema.valueSchema!, member));
    case 'map': {
      const entries = value instanceof Map ? [...value.entries()] : Object.entries(value as Record<string, unknown>);
      return entries.map(([key, member]) => [
        encodeConnectDefault(schema.keySchema!, key),
        encodeConnectDefault(schema.valueSchema!, member),
      ]);
    }
    case 'struct': {
      const struct = value as Struct;
      return Object.fromEntries(schema.fields.map((field) => [field.name, encodeConnectDefault(field.schema, struct.get(field.name))]));
    }
    default: return value;
  }
}

function decodeConnectDefault(schema: Schema, value: unknown): unknown {
  if (value === null) return null;
  switch (schema.type) {
    case 'int64':
      if (isRecord(value) && typeof value['$connect.int64'] === 'string') return BigInt(value['$connect.int64']);
      return value;
    case 'bytes':
      if (isRecord(value) && typeof value['$connect.bytes'] === 'string') return Buffer.from(value['$connect.bytes'], 'base64');
      return value;
    case 'array':
      if (!Array.isArray(value)) throw new ConnectDataError('Stored Connect array default is invalid');
      return value.map((member) => decodeConnectDefault(schema.valueSchema!, member));
    case 'map':
      if (!Array.isArray(value)) throw new ConnectDataError('Stored Connect map default is invalid');
      return new Map(value.map((entry) => {
        if (!Array.isArray(entry) || entry.length !== 2) throw new ConnectDataError('Stored Connect map entry default is invalid');
        return [
          decodeConnectDefault(schema.keySchema!, entry[0]),
          decodeConnectDefault(schema.valueSchema!, entry[1]),
        ];
      }));
    case 'struct': {
      if (!isRecord(value)) throw new ConnectDataError('Stored Connect struct default is invalid');
      const struct = new Struct(schema);
      for (const field of schema.fields) {
        if (Object.hasOwn(value, field.name)) {
          struct.put(field.name, decodeConnectDefault(field.schema, value[field.name]));
        }
      }
      return struct;
    }
    default:
      return value;
  }
}

function withDefaultValue(schema: Schema, defaultValue: unknown): Schema {
  const options: SchemaOptions = {
    optional: schema.optional,
    parameters: schema.parameters,
    ...(schema.name === undefined ? {} : { name: schema.name }),
    ...(schema.version === undefined ? {} : { version: schema.version }),
    ...(schema.doc === undefined ? {} : { doc: schema.doc }),
    defaultValue,
  };
  switch (schema.type) {
    case 'array': return Schema.array(schema.valueSchema!, options);
    case 'map': return Schema.map(schema.keySchema!, schema.valueSchema!, options);
    case 'struct': return Schema.struct(schema.fields, options);
    default: return Schema.primitive(schema.type, options);
  }
}

function parseStoredSchema(value: unknown): Schema | undefined {
  if (typeof value !== 'string') return undefined;
  let parsed: unknown;
  try {
    parsed = JSON.parse(value) as unknown;
  } catch (error) {
    throw new ConnectDataError('Stored Connect map key schema is invalid JSON', { cause: error });
  }
  if (!isAvroSchema(parsed)) throw new ConnectDataError('Stored Connect map key schema is invalid');
  return connectSchemaFromAvro(parsed);
}

function readFieldSchema(fields: unknown, fieldName: string): AvroSchema {
  if (!Array.isArray(fields)) throw new ConnectDataError('Avro entry record fields are missing');
  const field = fields.find((candidate) => isRecord(candidate) && candidate['name'] === fieldName);
  if (!isRecord(field) || !isAvroSchema(field['type'])) throw new ConnectDataError(`Avro entry record is missing ${fieldName}`);
  return field['type'];
}

function avroFullName(schema: AvroObject): string | undefined {
  const name = stringProperty(schema, 'name');
  if (name === undefined) return undefined;
  const namespace = stringProperty(schema, 'namespace');
  return namespace === undefined ? name : `${namespace}.${name}`;
}

function splitAvroName(fullName: string): { readonly name: string; readonly namespace?: string } {
  const split = fullName.lastIndexOf('.');
  const name = split < 0 ? fullName : fullName.slice(split + 1);
  const namespace = split < 0 ? undefined : fullName.slice(0, split);
  if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(name) ||
    (namespace !== undefined && namespace.split('.').some((part) => !/^[A-Za-z_][A-Za-z0-9_]*$/.test(part)))) {
    throw new ConnectDataError(`Connect schema name ${fullName} is not a valid Avro name`);
  }
  return { name, ...(namespace === undefined ? {} : { namespace }) };
}

function readSchemaId(value: unknown): number {
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0 || value > 0xffff_ffff) {
    throw new ConnectDataError('Schema Registry response contains an invalid schema ID');
  }
  return value;
}

function registryError(body: string): string {
  if (body.length === 0) return 'empty response';
  try {
    const parsed = JSON.parse(body) as unknown;
    if (isRecord(parsed)) {
      const message = parsed['message'] ?? parsed['error_code'];
      if (typeof message === 'string' || typeof message === 'number') return String(message);
    }
  } catch {
    return body.slice(0, 500);
  }
  return body.slice(0, 500);
}

function ensureTrailingSlash(url: URL): string {
  return url.href.endsWith('/') ? url.href : `${url.href}/`;
}

function optionalString(value: unknown, name: string): string | undefined {
  if (value === undefined || value === null) return undefined;
  if (typeof value !== 'string' || value.trim().length === 0) throw new ConnectDataError(`${name} must be a non-empty string`);
  return value.trim();
}

function readBoolean(value: unknown, defaultValue: boolean, name: string): boolean {
  if (value === undefined) return defaultValue;
  if (value === true || value === 'true') return true;
  if (value === false || value === 'false') return false;
  throw new ConnectDataError(`${name} must be a boolean`);
}

function readPositiveInteger(value: unknown, defaultValue: number, name: string): number {
  if (value === undefined || value === null || value === '') return defaultValue;
  const number = typeof value === 'number' ? value : typeof value === 'string' ? Number(value) : Number.NaN;
  if (!Number.isSafeInteger(number) || number < 1 || number > 2_147_483_647) {
    throw new ConnectDataError(`${name} must be a positive integer`);
  }
  return number;
}

function integerProperty(value: unknown): number | undefined {
  return typeof value === 'number' && Number.isSafeInteger(value) ? value : undefined;
}

function stringProperty(object: AvroObject, key: string): string | undefined {
  return typeof object[key] === 'string' ? object[key] as string : undefined;
}

function stringRecordProperty(value: unknown): Readonly<Record<string, string>> | undefined {
  if (!isRecord(value) || Object.values(value).some((member) => typeof member !== 'string')) return undefined;
  return value as Record<string, string>;
}

function isAvroSchema(value: unknown): value is AvroSchema {
  return typeof value === 'string' || Array.isArray(value) || isRecord(value);
}

function isAvroUnion(value: AvroSchema): value is readonly AvroSchema[] {
  return Array.isArray(value);
}

function isRecord(value: unknown): value is AvroObject {
  if (typeof value !== 'object' || value === null || Array.isArray(value) || value instanceof Uint8Array) return false;
  const prototype = Object.getPrototypeOf(value) as unknown;
  return prototype === Object.prototype || prototype === null;
}

function toBigInt(value: unknown, name: string): bigint {
  if (typeof value === 'bigint') {
    if (value < MIN_INT64 || value > MAX_INT64) throw new ConnectDataError(`${name} is outside the Avro long range`);
    return value;
  }
  if (typeof value === 'number' && Number.isSafeInteger(value)) return BigInt(value);
  if (typeof value === 'string' && /^-?\d+$/.test(value)) {
    const integer = BigInt(value);
    if (integer < MIN_INT64 || integer > MAX_INT64) throw new ConnectDataError(`${name} is outside the Avro long range`);
    return integer;
  }
  throw new ConnectDataError(`${name} must be an exact 64-bit integer`);
}
