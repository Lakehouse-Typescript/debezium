/// <reference lib="esnext.disposable" preserve="true" />
import { ConnectDataError, RetriableConnectError, Schema, Struct, type SchemaFieldDefinition, type SchemaOptions } from './data.js';
import { JsonNumber, parseConnectJson, stringifyConnectJson } from './converter.js';
import type { Converter, SchemaAndValue } from './converter.js';
import type { RecordHeader } from './record.js';

type JsonSchemaObject = Record<string, unknown>;
type JsonSchemaDecimalFormat = 'BASE64' | 'NUMERIC';

interface RegistryReference {
  readonly name: string;
  readonly subject: string;
  readonly version: number;
}

interface RegistrySchemaResponse {
  readonly id?: unknown;
  readonly schema?: unknown;
  readonly schemaType?: unknown;
  readonly references?: unknown;
}

interface JsonSchemaConverterOptions {
  useOptionalForNonRequired: boolean;
  objectAdditionalProperties: boolean;
  replaceNullWithDefault: boolean;
  decimalFormat: JsonSchemaDecimalFormat;
}

const DEFAULT_REQUEST_TIMEOUT_MS = 30_000;
const CONNECT_TYPE = 'connect.type';
const CONNECT_VERSION = 'connect.version';
const CONNECT_PARAMETERS = 'connect.parameters';
const CONNECT_INDEX = 'connect.index';
const CONNECT_MAP = 'map';
const CONNECT_ENUM = 'io.confluent.connect.json.Enum';
const CONNECT_ONE_OF = 'io.confluent.connect.json.OneOf';
const CONNECT_ONE_OF_FIELD = `${CONNECT_ONE_OF}.field.`;
const DECIMAL_SCHEMA_NAME = 'org.apache.kafka.connect.data.Decimal';

/** Converts Connect records to JSON with Confluent-compatible Schema Registry framing. */
export class JsonSchemaConverter implements Converter {
  private registry: JsonSchemaRegistryClient | undefined;
  private isKey = false;
  private autoRegisterSchemas = true;
  private normalizeSchemas = false;
  private subjectNameStrategy: 'topic' | 'record' | 'topic-record' = 'topic';
  private readonly schemaOptions: JsonSchemaConverterOptions = {
    useOptionalForNonRequired: false,
    objectAdditionalProperties: true,
    replaceNullWithDefault: true,
    decimalFormat: 'BASE64',
  };
  private closed = false;

  configure(config: Readonly<Record<string, unknown>>, isKey: boolean): void {
    this.close();
    this.closed = false;
    this.isKey = isKey;
    this.autoRegisterSchemas = readBoolean(config['auto.register.schemas'], true, 'auto.register.schemas');
    this.normalizeSchemas = readBoolean(config['normalize.schemas'], false, 'normalize.schemas');
    this.subjectNameStrategy = subjectStrategy(config['subject.name.strategy']);
    this.schemaOptions.useOptionalForNonRequired = readBoolean(
      config['use.optional.for.nonrequired'], false, 'use.optional.for.nonrequired',
    );
    this.schemaOptions.objectAdditionalProperties = readBoolean(
      config['object.additional.properties'], true, 'object.additional.properties',
    );
    this.schemaOptions.replaceNullWithDefault = readBoolean(
      config['replace.null.with.default'], true, 'replace.null.with.default',
    );
    this.schemaOptions.decimalFormat = readDecimalFormat(config['decimal.format']);
    this.registry = new JsonSchemaRegistryClient(config);
  }

  fromConnectData(
    _topic: string,
    _schema: Schema | null,
    value: unknown,
    _headers?: readonly RecordHeader[],
  ): Uint8Array | null {
    if (value === null) return null;
    throw new ConnectDataError('JSON Schema registry serialization is asynchronous; use fromConnectDataAsync');
  }

  async fromConnectDataAsync(
    topic: string,
    schema: Schema | null,
    value: unknown,
    _headers?: readonly RecordHeader[],
  ): Promise<Uint8Array | null> {
    if (this.closed) throw new ConnectDataError('JSON Schema converter is closed');
    if (value === null) return null;
    const connectSchema = schema ?? (value instanceof Struct ? value.schema : inferSchema(value, 'ConnectRecord'));
    const jsonSchema = schemaToJsonSchema(connectSchema, this.schemaOptions);
    const jsonValue = connectValueToJson(connectSchema, value, this.schemaOptions);
    const schemaText = stringifyConnectJson(jsonSchema);
    const subject = subjectFor(topic, connectSchema, this.isKey, this.subjectNameStrategy);
    const schemaId = await this.requireRegistry().register(subject, schemaText, {
      autoRegister: this.autoRegisterSchemas,
      normalize: this.normalizeSchemas,
    });
    const prefix = schemaIdBytes(schemaId);
    return Buffer.concat([prefix, Buffer.from(stringifyConnectJson(jsonValue), 'utf8')]);
  }

  toConnectData(_topic: string, value: Uint8Array | null): SchemaAndValue {
    if (value === null) return Object.freeze({ schema: null, value: null });
    throw new ConnectDataError('JSON Schema registry deserialization is asynchronous; use toConnectDataAsync');
  }

  async toConnectDataAsync(topic: string, value: Uint8Array | null): Promise<SchemaAndValue> {
    if (this.closed) throw new ConnectDataError('JSON Schema converter is closed');
    if (value === null) return Object.freeze({ schema: null, value: null });
    const bytes = Buffer.from(value);
    if (bytes.length < 5 || bytes[0] !== 0) {
      throw new ConnectDataError(`JSON Schema record on ${topic} does not have a Confluent schema ID prefix`);
    }
    const id = bytes.readUInt32BE(1);
    const registrySchema = await this.requireRegistry().schemaById(id);
    if (registrySchema.schemaType !== undefined && registrySchema.schemaType !== 'JSON') {
      throw new ConnectDataError(`Schema Registry ID ${id} uses ${String(registrySchema.schemaType)}, not JSON`);
    }
    if (typeof registrySchema.schema !== 'string') {
      throw new ConnectDataError(`Schema Registry ID ${id} did not return a JSON Schema`);
    }
    let jsonSchema: JsonSchemaObject;
    let jsonValue: unknown;
    try {
      jsonSchema = await this.requireRegistry().resolvedSchema(registrySchema);
      jsonValue = parseConnectJson(bytes.subarray(5));
      const schema = connectSchemaFromJsonSchema(jsonSchema, this.schemaOptions);
      const decoded = connectValueFromJson(schema, jsonValue, this.schemaOptions);
      return Object.freeze({ schema, value: decoded });
    } catch (error) {
      if (error instanceof ConnectDataError) throw error;
      throw new ConnectDataError(`Could not decode JSON Schema data for Schema Registry ID ${id}`, { cause: error });
    }
  }

  close(): void {
    this.registry?.close();
    this.registry = undefined;
    this.closed = true;
  }

  [Symbol.dispose](): void {
    this.close();
  }

  private requireRegistry(): JsonSchemaRegistryClient {
    const registry = this.registry;
    if (registry === undefined || this.closed) throw new ConnectDataError('JSON Schema converter is not configured');
    return registry;
  }
}

class JsonSchemaRegistryClient {
  private readonly urls: readonly URL[];
  private readonly authorization: string | undefined;
  private readonly requestTimeoutMs: number;
  private readonly schemaIds = new Map<string, number>();
  private readonly schemas = new Map<number, RegistrySchemaResponse>();
  private readonly versionSchemas = new Map<string, RegistrySchemaResponse>();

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

  async register(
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
      body: JSON.stringify({ schemaType: 'JSON', schema, references: [] }),
    });
    const id = readSchemaId(response.id);
    this.schemaIds.set(cacheKey, id);
    this.schemas.set(id, { id, schema, schemaType: 'JSON', references: [] });
    return id;
  }

  async schemaById(id: number): Promise<RegistrySchemaResponse> {
    const cached = this.schemas.get(id);
    if (cached !== undefined) return cached;
    const response = await this.request<RegistrySchemaResponse>(`/schemas/ids/${id}`);
    if (typeof response.schema !== 'string') {
      throw new ConnectDataError(`Schema Registry ID ${id} did not return a JSON Schema`);
    }
    this.schemas.set(id, response);
    return response;
  }

  async schemaByVersion(subject: string, version: number): Promise<RegistrySchemaResponse> {
    const key = `${subject}\n${version}`;
    const cached = this.versionSchemas.get(key);
    if (cached !== undefined) return cached;
    const response = await this.request<RegistrySchemaResponse>(
      `/subjects/${encodeURIComponent(subject)}/versions/${version}`,
    );
    this.versionSchemas.set(key, response);
    return response;
  }

  async resolvedSchema(response: RegistrySchemaResponse): Promise<JsonSchemaObject> {
    if (typeof response.schema !== 'string') throw new ConnectDataError('JSON Schema text is missing');
    const references = new Map<string, JsonSchemaObject>();
    const active = new Set<string>();
    const visit = async (current: RegistrySchemaResponse, depth: number): Promise<JsonSchemaObject> => {
      if (depth > 64) throw new ConnectDataError('JSON Schema references exceed the maximum nesting depth');
      if (typeof current.schema !== 'string') throw new ConnectDataError('JSON Schema reference has no schema text');
      const parsed = parseJsonSchema(current.schema);
      for (const reference of parseReferences(current.references)) {
        const key = `${reference.subject}\n${reference.version}`;
        if (active.has(key)) throw new ConnectDataError('JSON Schema references contain a cycle');
        active.add(key);
        const referenced = await this.schemaByVersion(reference.subject, reference.version);
        if (referenced.schemaType !== undefined && referenced.schemaType !== 'JSON') {
          throw new ConnectDataError(`Referenced schema ${reference.subject} is not JSON`);
        }
        const resolved = await visit(referenced, depth + 1);
        references.set(reference.name, resolved);
        active.delete(key);
      }
      const resolved = inlineJsonReferences(parsed, parsed, references, new Set(), depth);
      if (!isRecord(resolved)) throw new ConnectDataError('Resolved JSON Schema root must be an object');
      return resolved;
    };
    return visit(response, 0);
  }

  close(): void {
    this.schemaIds.clear();
    this.schemas.clear();
    this.versionSchemas.clear();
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

function schemaToJsonSchema(
  schema: Schema,
  options: JsonSchemaConverterOptions,
  fieldIndex?: number,
): JsonSchemaObject {
  let result: JsonSchemaObject;
  switch (schema.type) {
    case 'int8':
    case 'int16':
    case 'int32':
    case 'int64':
      result = { type: 'integer', [CONNECT_TYPE]: schema.type };
      break;
    case 'float32':
    case 'float64':
      result = { type: 'number', [CONNECT_TYPE]: schema.type };
      break;
    case 'boolean':
      result = { type: 'boolean' };
      break;
    case 'string': {
      const enumValues = enumValuesForSchema(schema);
      result = enumValues === undefined ? { type: 'string' } : { type: 'string', enum: enumValues };
      break;
    }
    case 'bytes':
      result = schema.name === DECIMAL_SCHEMA_NAME && options.decimalFormat === 'NUMERIC'
        ? { type: 'number', [CONNECT_TYPE]: 'bytes' }
        : { type: 'string', contentEncoding: 'base64', [CONNECT_TYPE]: 'bytes' };
      break;
    case 'array':
      result = { type: 'array', items: schemaToJsonSchema(schema.valueSchema!, options) };
      break;
    case 'map':
      if (schema.keySchema!.type === 'string' && !schema.keySchema!.optional) {
        result = {
          type: 'object',
          additionalProperties: schemaToJsonSchema(schema.valueSchema!, options),
          [CONNECT_TYPE]: CONNECT_MAP,
        };
      } else {
        result = {
          type: 'array',
          items: {
            type: 'object',
            properties: {
              key: schemaToJsonSchema(schema.keySchema!, options),
              value: schemaToJsonSchema(schema.valueSchema!, options),
            },
            required: ['key', 'value'],
            additionalProperties: false,
          },
          [CONNECT_TYPE]: CONNECT_MAP,
        };
      }
      break;
    case 'struct': {
      if (isOneOfSchema(schema)) {
        result = {
          oneOf: schema.fields.map((field) => schemaToJsonSchema(field.schema.withOptional(false), options)),
        };
        break;
      }
      const properties: JsonSchemaObject = {};
      const required: string[] = [];
      schema.fields.forEach((field, index) => {
        properties[field.name] = schemaToJsonSchema(field.schema, options, index);
        if (!field.schema.optional) required.push(field.name);
      });
      result = {
        type: 'object',
        properties,
        ...(required.length === 0 ? {} : { required }),
        ...(options.objectAdditionalProperties ? {} : { additionalProperties: false }),
      };
      break;
    }
  }

  if (schema.name !== undefined && result['title'] === undefined) result['title'] = schema.name;
  if (schema.doc !== undefined) result['description'] = schema.doc;
  if (schema.version !== undefined) result[CONNECT_VERSION] = schema.version;
  const parameters = Object.fromEntries(Object.entries(schema.parameters)
    .filter(([key]) => !key.startsWith('io.confluent.connect.json')));
  if (Object.keys(parameters).length > 0) result[CONNECT_PARAMETERS] = parameters;
  if (schema.hasDefaultValue) result['default'] = connectValueToJson(schema, schema.defaultValue, options, false);
  if (schema.optional) {
    result = {
      oneOf: [{ type: 'null' }, result],
      ...(fieldIndex === undefined ? {} : { [CONNECT_INDEX]: fieldIndex }),
    };
  } else if (fieldIndex !== undefined) {
    result[CONNECT_INDEX] = fieldIndex;
  }
  return result;
}

function connectSchemaFromJsonSchema(
  node: JsonSchemaObject,
  options: JsonSchemaConverterOptions,
  fallbackVersion?: number,
  forceOptional = false,
): Schema {
  let schemaNode = node;
  let optional = forceOptional;
  const schemaType = schemaNode['type'];
  if (Array.isArray(schemaType)) {
    const types = schemaType.filter((type) => type !== 'null');
    optional ||= types.length !== schemaType.length;
    if (types.length !== 1) throw new ConnectDataError('JSON Schema type unions must have one non-null type');
    schemaNode = { ...schemaNode, type: types[0] };
  }
  for (const keyword of ['oneOf', 'anyOf'] as const) {
    const alternatives = schemaNode[keyword];
    if (!Array.isArray(alternatives)) continue;
    const branches = alternatives.filter(isRecord);
    const nullBranches = branches.filter(isNullSchema);
    const valueBranches = branches.filter((branch) => !isNullSchema(branch));
    if (nullBranches.length > 0 && valueBranches.length === 1) {
      optional = true;
      schemaNode = { ...valueBranches[0]! };
      break;
    }
    if (branches.length === 1) {
      schemaNode = { ...branches[0]! };
      break;
    }
    optional ||= nullBranches.length > 0;
    return buildOneOfSchema(branches, options, fallbackVersion, optional, schemaNode);
  }

  const type = schemaNode['type'];
  const connectType = schemaNode[CONNECT_TYPE];
  let base: Schema;
  if (connectType === 'bytes') {
    base = Schema.BYTES_SCHEMA;
  } else if (type === 'boolean') {
    base = Schema.BOOLEAN_SCHEMA;
  } else if (type === 'integer' || type === 'number') {
    base = numericSchema(type, connectType);
  } else if (type === 'string') {
    if (connectType === 'bytes') base = Schema.BYTES_SCHEMA;
    else base = stringSchema(schemaNode);
  } else if (type === 'array') {
    const items = schemaNode['items'];
    if (!isRecord(items)) throw new ConnectDataError('JSON Schema array must define an object-valued items schema');
    if (connectType === CONNECT_MAP) {
      const itemProperties = items['properties'];
      if (!isRecord(itemProperties) || !isRecord(itemProperties['key']) || !isRecord(itemProperties['value'])) {
        throw new ConnectDataError('JSON Schema encoded map entries must define key and value schemas');
      }
      base = Schema.map(
        connectSchemaFromJsonSchema(itemProperties['key'], options),
        connectSchemaFromJsonSchema(itemProperties['value'], options),
      );
    } else {
      base = Schema.array(connectSchemaFromJsonSchema(items, options));
    }
  } else if (type === 'object') {
    const properties = schemaNode['properties'];
    if (connectType === CONNECT_MAP || !isRecord(properties) && isRecord(schemaNode['additionalProperties'])) {
      const valueNode = schemaNode['additionalProperties'];
      if (!isRecord(valueNode)) throw new ConnectDataError('JSON Schema map must define additionalProperties');
      base = Schema.map(Schema.STRING_SCHEMA, connectSchemaFromJsonSchema(valueNode, options));
    } else {
      const definitions = isRecord(properties) ? Object.entries(properties) : [];
      const required = new Set(Array.isArray(schemaNode['required'])
        ? schemaNode['required'].filter((name): name is string => typeof name === 'string')
        : []);
      definitions.sort(([leftName, leftSchema], [rightName, rightSchema]) => {
        const leftIndex = fieldIndex(leftSchema, definitions.findIndex(([name]) => name === leftName));
        const rightIndex = fieldIndex(rightSchema, definitions.findIndex(([name]) => name === rightName));
        return leftIndex - rightIndex;
      });
      const fields: SchemaFieldDefinition[] = definitions.map(([name, fieldSchema]) => {
        if (!isRecord(fieldSchema)) throw new ConnectDataError(`JSON Schema field ${name} must have an object schema`);
        const optional = options.useOptionalForNonRequired && !required.has(name);
        return { name, schema: connectSchemaFromJsonSchema(fieldSchema, options, undefined, optional) };
      });
      base = Schema.struct(fields);
    }
  } else if (Array.isArray(schemaNode['enum']) && schemaNode['enum'].every((value) => typeof value === 'string')) {
    base = stringSchema(schemaNode);
  } else {
    throw new ConnectDataError(`JSON Schema type ${String(type ?? '<unspecified>')} is not supported by Connect`);
  }

  const schemaOptions = schemaOptionsFromJson(schemaNode, fallbackVersion, optional);
  let result = withSchemaOptions(base, schemaOptions);
  if (Object.hasOwn(schemaNode, 'default')) {
    const defaultValue = connectValueFromJson(result, schemaNode['default'], {
      ...options,
      replaceNullWithDefault: false,
    });
    result = withSchemaOptions(base, { ...schemaOptions, defaultValue });
  }
  return result;
}

function buildOneOfSchema(
  branches: readonly JsonSchemaObject[],
  options: JsonSchemaConverterOptions,
  fallbackVersion: number | undefined,
  optional: boolean,
  metadata: JsonSchemaObject,
): Schema {
  const values = branches.filter((branch) => !isNullSchema(branch));
  if (values.length === 0) throw new ConnectDataError('JSON Schema union contains no non-null alternatives');
  const fields = values.map((branch, index) => ({
    name: `${CONNECT_ONE_OF_FIELD}${index}`,
    schema: connectSchemaFromJsonSchema(branch, options, undefined, true),
  }));
  const schemaOptions = schemaOptionsFromJson(metadata, fallbackVersion, optional);
  const parameters = { ...schemaOptions.parameters, [CONNECT_ONE_OF]: 'true' };
  return Schema.struct(fields, { ...schemaOptions, name: schemaOptions.name ?? CONNECT_ONE_OF, parameters });
}

function numericSchema(type: unknown, connectType: unknown): Schema {
  if (connectType === 'int8') return Schema.INT8_SCHEMA;
  if (connectType === 'int16') return Schema.INT16_SCHEMA;
  if (connectType === 'int32') return Schema.INT32_SCHEMA;
  if (connectType === 'int64') return Schema.INT64_SCHEMA;
  if (connectType === 'float32') return Schema.FLOAT32_SCHEMA;
  if (connectType === 'float64') return Schema.FLOAT64_SCHEMA;
  return type === 'integer' ? Schema.INT64_SCHEMA : Schema.FLOAT64_SCHEMA;
}

function stringSchema(node: JsonSchemaObject): Schema {
  const enumValues = node['enum'];
  if (!Array.isArray(enumValues) || !enumValues.every((value) => typeof value === 'string')) return Schema.STRING_SCHEMA;
  const parameters: Record<string, string> = { [CONNECT_ENUM]: '' };
  for (const [index, value] of enumValues.entries()) parameters[`${CONNECT_ENUM}.${value}`] = String(index);
  return Schema.primitive('string', { parameters });
}

function schemaOptionsFromJson(
  node: JsonSchemaObject,
  fallbackVersion: number | undefined,
  optional: boolean,
): SchemaOptions {
  const version = readOptionalInteger(node[CONNECT_VERSION], CONNECT_VERSION);
  const rawParameters = node[CONNECT_PARAMETERS];
  let parameters: Record<string, string> | undefined;
  if (rawParameters !== undefined) {
    if (!isRecord(rawParameters) || Object.values(rawParameters).some((value) => typeof value !== 'string')) {
      throw new ConnectDataError('JSON Schema connect.parameters must be an object of string values');
    }
    parameters = rawParameters as Record<string, string>;
  }
  return {
    optional,
    ...(typeof node['title'] === 'string' && node['title'].length > 0 ? { name: node['title'] } : {}),
    ...(typeof node['description'] === 'string' ? { doc: node['description'] } : {}),
    ...(version === undefined ? fallbackVersion === undefined ? {} : { version: fallbackVersion } : { version }),
    ...(parameters === undefined ? {} : { parameters }),
  };
}

function withSchemaOptions(schema: Schema, options: SchemaOptions): Schema {
  const merged: SchemaOptions = {
    optional: options.optional ?? schema.optional,
    ...(options.name === undefined ? schema.name === undefined ? {} : { name: schema.name } : { name: options.name }),
    ...(options.version === undefined
      ? schema.version === undefined ? {} : { version: schema.version }
      : { version: options.version }),
    ...(options.doc === undefined ? schema.doc === undefined ? {} : { doc: schema.doc } : { doc: options.doc }),
    parameters: options.parameters === undefined
      ? schema.parameters
      : { ...schema.parameters, ...options.parameters },
    ...(Object.hasOwn(options, 'defaultValue')
      ? { defaultValue: options.defaultValue }
      : schema.hasDefaultValue ? { defaultValue: schema.defaultValue } : {}),
  };
  switch (schema.type) {
    case 'array': return Schema.array(schema.valueSchema!, merged);
    case 'map': return Schema.map(schema.keySchema!, schema.valueSchema!, merged);
    case 'struct': return Schema.struct(schema.fields, merged);
    default: return Schema.primitive(schema.type, merged);
  }
}

function connectValueToJson(
  schema: Schema,
  value: unknown,
  options: JsonSchemaConverterOptions,
  replaceNullWithDefault = options.replaceNullWithDefault,
): unknown {
  if (value === null) {
    if (replaceNullWithDefault && schema.hasDefaultValue && schema.defaultValue !== null) {
      return connectValueToJson(schema, schema.defaultValue, options, false);
    }
    if (schema.optional) return null;
    throw new ConnectDataError('A required JSON Schema value cannot be null');
  }
  if (schema.type === 'struct') value = asStruct(schema, value);
  schema.validate(value);
  if (schema.type === 'struct' && isOneOfSchema(schema)) {
    const struct = asStruct(schema, value);
    const values = schema.fields.filter((field) => struct.has(field.name) && struct.get(field.name) !== null);
    if (values.length !== 1) throw new ConnectDataError('A JSON Schema oneOf value must set exactly one alternative');
    const field = values[0]!;
    return connectValueToJson(field.schema, struct.get(field.name), options);
  }
  switch (schema.type) {
    case 'int64': return value;
    case 'bytes': {
      const bytes = Buffer.from(value as Uint8Array);
      if (schema.name === DECIMAL_SCHEMA_NAME && options.decimalFormat === 'NUMERIC') {
        return new JsonNumber(decimalFromBytes(bytes, decimalScale(schema)));
      }
      return bytes.toString('base64');
    }
    case 'array':
      return (value as readonly unknown[]).map((member) => connectValueToJson(schema.valueSchema!, member, options));
    case 'map': {
      const entries = mapEntries(value);
      if (schema.keySchema!.type === 'string' && !schema.keySchema!.optional) {
        const object: JsonSchemaObject = {};
        for (const [key, member] of entries) {
          schema.keySchema!.validate(key);
          object[key as string] = connectValueToJson(schema.valueSchema!, member, options);
        }
        return object;
      }
      return entries.map(([key, member]) => ({
        key: connectValueToJson(schema.keySchema!, key, options),
        value: connectValueToJson(schema.valueSchema!, member, options),
      }));
    }
    case 'struct': {
      const struct = asStruct(schema, value);
      const object: JsonSchemaObject = {};
      for (const field of schema.fields) {
        const member = struct.has(field.name)
          ? struct.get(field.name)
          : field.schema.hasDefaultValue ? field.schema.defaultValue : null;
        object[field.name] = connectValueToJson(field.schema, member, options);
      }
      return object;
    }
    default: return value;
  }
}

function connectValueFromJson(
  schema: Schema,
  value: unknown,
  options: JsonSchemaConverterOptions,
): unknown {
  if (value === null || value === undefined) {
    if (options.replaceNullWithDefault && schema.hasDefaultValue && schema.defaultValue !== null) {
      return cloneDefault(schema, schema.defaultValue);
    }
    if (schema.optional) return null;
    throw new ConnectDataError('A required JSON Schema value cannot be null or missing');
  }
  if (schema.type === 'struct' && isOneOfSchema(schema)) {
    const field = schema.fields.find((candidate) => jsonValueMatchesSchema(candidate.schema, value));
    if (field === undefined) throw new ConnectDataError('JSON value did not match a JSON Schema oneOf alternative');
    return new Struct(schema).put(field.name, connectValueFromJson(field.schema, value, options));
  }
  switch (schema.type) {
    case 'int8':
    case 'int16':
    case 'int32':
      return validateAndReturn(schema, jsonNumber(value, schema.type));
    case 'int64':
      return validateAndReturn(schema, jsonInteger(value, schema.type));
    case 'float32':
    case 'float64':
      return validateAndReturn(schema, jsonNumber(value, schema.type));
    case 'boolean':
      if (typeof value !== 'boolean') throw new ConnectDataError('JSON value must be a boolean');
      return value;
    case 'string': {
      if (typeof value !== 'string') throw new ConnectDataError('JSON value must be a string');
      validateEnum(schema, value);
      return value;
    }
    case 'bytes': {
      const bytes = schema.name === DECIMAL_SCHEMA_NAME && options.decimalFormat === 'NUMERIC'
        ? decimalToBytes(jsonNumberText(value), decimalScale(schema))
        : typeof value === 'string' ? Buffer.from(value, 'base64') : null;
      if (bytes === null) throw new ConnectDataError('JSON bytes value must be base64 text');
      return bytes;
    }
    case 'array':
      if (!Array.isArray(value)) throw new ConnectDataError('JSON value must be an array');
      return value.map((member) => connectValueFromJson(schema.valueSchema!, member, options));
    case 'map': {
      const result = new Map<unknown, unknown>();
      if (isRecord(value)) {
        for (const [key, member] of Object.entries(value)) {
          result.set(connectValueFromJson(schema.keySchema!, key, options),
            connectValueFromJson(schema.valueSchema!, member, options));
        }
        return result;
      }
      if (!Array.isArray(value)) throw new ConnectDataError('JSON map value must be an object or an array of entries');
      for (const entry of value) {
        if (!isRecord(entry) || !Object.hasOwn(entry, 'key') || !Object.hasOwn(entry, 'value')) {
          throw new ConnectDataError('JSON map entry must contain key and value');
        }
        result.set(connectValueFromJson(schema.keySchema!, entry['key'], options),
          connectValueFromJson(schema.valueSchema!, entry['value'], options));
      }
      return result;
    }
    case 'struct': {
      if (!isRecord(value)) throw new ConnectDataError('JSON struct value must be an object');
      const result = new Struct(schema);
      for (const field of schema.fields) {
        const raw = Object.hasOwn(value, field.name) ? value[field.name] : undefined;
        if (raw === undefined && !field.schema.hasDefaultValue && field.schema.optional) continue;
        const member = connectValueFromJson(field.schema, raw, options);
        if (member !== null) result.put(field.name, member);
      }
      return result;
    }
  }
}

function jsonValueMatchesSchema(schema: Schema, value: unknown): boolean {
  if (value === null) return schema.optional;
  switch (schema.type) {
    case 'int8':
    case 'int16':
    case 'int32':
    case 'int64': return value instanceof JsonNumber ? value.isInteger : typeof value === 'bigint' || Number.isSafeInteger(value);
    case 'float32':
    case 'float64': return value instanceof JsonNumber || typeof value === 'number';
    case 'boolean': return typeof value === 'boolean';
    case 'string': return typeof value === 'string';
    case 'bytes': return typeof value === 'string';
    case 'array': return Array.isArray(value);
    case 'map': return isRecord(value) || Array.isArray(value);
    case 'struct': return isRecord(value);
  }
}

function validateAndReturn(schema: Schema, value: unknown): unknown {
  schema.validate(value);
  return value;
}

function validateEnum(schema: Schema, value: string): void {
  const values = enumValuesForSchema(schema);
  if (values !== undefined && !values.includes(value)) {
    throw new ConnectDataError(`JSON string ${value} is not included in the Connect enum`);
  }
}

function enumValuesForSchema(schema: Schema): string[] | undefined {
  if (!Object.hasOwn(schema.parameters, CONNECT_ENUM)) return undefined;
  return Object.keys(schema.parameters)
    .filter((key) => key.startsWith(`${CONNECT_ENUM}.`))
    .map((key) => key.slice(CONNECT_ENUM.length + 1));
}

function isOneOfSchema(schema: Schema): boolean {
  return schema.type === 'struct' && (schema.name === CONNECT_ONE_OF || Object.hasOwn(schema.parameters, CONNECT_ONE_OF));
}

function asStruct(schema: Schema, value: unknown): Struct {
  if (value instanceof Struct) {
    if (schema.equals(value.schema)) return value;
    if (!sameStructShape(schema, value.schema)) {
      throw new ConnectDataError('JSON Schema value uses a different struct schema');
    }
    const result = new Struct(schema);
    for (const field of schema.fields) {
      if (value.has(field.name)) result.put(field.name, value.get(field.name));
    }
    return result;
  }
  if (!isRecord(value)) throw new ConnectDataError('A JSON Schema record must be a Struct or plain object');
  const result = new Struct(schema);
  for (const field of schema.fields) {
    if (Object.hasOwn(value, field.name)) result.put(field.name, value[field.name]);
  }
  return result;
}

function sameStructShape(left: Schema, right: Schema): boolean {
  return left.type === 'struct' && right.type === 'struct' && left.name === right.name &&
    left.version === right.version && left.doc === right.doc && left.optional === right.optional &&
    Object.keys(left.parameters).length === Object.keys(right.parameters).length &&
    Object.entries(left.parameters).every(([key, value]) => right.parameters[key] === value) &&
    left.fields.length === right.fields.length && left.fields.every((field, index) => {
      const other = right.fields[index];
      return other !== undefined && field.name === other.name && field.schema.equals(other.schema);
    });
}

function inferSchema(value: unknown, name: string): Schema {
  if (typeof value === 'string') return Schema.STRING_SCHEMA;
  if (typeof value === 'boolean') return Schema.BOOLEAN_SCHEMA;
  if (typeof value === 'bigint') return Schema.INT64_SCHEMA;
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) throw new ConnectDataError('JSON Schema numbers must be finite');
    if (Number.isInteger(value) && Number.isSafeInteger(value)) {
      return value >= -2_147_483_648 && value <= 2_147_483_647 ? Schema.INT32_SCHEMA : Schema.INT64_SCHEMA;
    }
    return Schema.FLOAT64_SCHEMA;
  }
  if (value instanceof Uint8Array) return Schema.BYTES_SCHEMA;
  if (Array.isArray(value)) {
    if (value.length === 0) throw new ConnectDataError('JSON Schema cannot infer an array schema from an empty array');
    return Schema.array(inferSchema(value[0], `${name}Item`));
  }
  if (value instanceof Map) {
    const first = value.values().next();
    if (first.done) throw new ConnectDataError('JSON Schema cannot infer a map schema from an empty map');
    const key = value.keys().next().value as unknown;
    return Schema.map(inferSchema(key, `${name}Key`), inferSchema(first.value, `${name}Value`));
  }
  if (isRecord(value)) {
    return Schema.struct(Object.entries(value).map(([field, member]) => ({
      name: field,
      schema: member === null ? Schema.STRING_SCHEMA.withOptional() : inferSchema(member, `${name}${field}`),
    })), { name });
  }
  throw new ConnectDataError(`JSON Schema converter cannot infer a Connect schema for ${typeof value}`);
}

function subjectFor(
  topic: string,
  schema: Schema,
  isKey: boolean,
  strategy: 'topic' | 'record' | 'topic-record',
): string {
  if (strategy === 'topic') return `${topic}-${isKey ? 'key' : 'value'}`;
  const name = schema.name;
  if (name === undefined) throw new ConnectDataError(`JSON Schema ${strategy} strategy requires a named schema`);
  return strategy === 'record' ? name : `${topic}-${name}`;
}

function subjectStrategy(value: unknown): 'topic' | 'record' | 'topic-record' {
  const strategy = value === undefined ? 'topic' : optionalString(value, 'subject.name.strategy');
  if (strategy === 'topic' || strategy === 'io.confluent.kafka.serializers.subject.TopicNameStrategy') return 'topic';
  if (strategy === 'record' || strategy === 'io.confluent.kafka.serializers.subject.RecordNameStrategy') return 'record';
  if (strategy === 'topic-record' || strategy === 'io.confluent.kafka.serializers.subject.TopicRecordNameStrategy') {
    return 'topic-record';
  }
  throw new ConnectDataError(`JSON Schema subject.name.strategy ${strategy} is not supported`);
}

function registryUrls(config: Readonly<Record<string, unknown>>): readonly URL[] {
  const confluent = optionalString(config['schema.registry.url'], 'schema.registry.url');
  const apicurio = optionalString(config['apicurio.registry.url'], 'apicurio.registry.url');
  const configured = confluent ?? apicurio;
  if (configured === undefined) {
    throw new ConnectDataError('JSON Schema converter requires schema.registry.url or apicurio.registry.url');
  }
  const urls = configured.split(',').map((entry) => entry.trim()).filter(Boolean).map((entry) => {
    let url: URL;
    try {
      url = new URL(entry);
    } catch (error) {
      throw new ConnectDataError(`Schema Registry URL ${entry} is invalid`, { cause: error });
    }
    if (!['http:', 'https:'].includes(url.protocol)) {
      throw new ConnectDataError(`Schema Registry URL ${entry} must use HTTP or HTTPS`);
    }
    if (confluent === undefined) url = apicurioCompatibilityUrl(url);
    return url;
  });
  if (urls.length === 0) throw new ConnectDataError('At least one Schema Registry URL is required');
  return Object.freeze(urls);
}

function apicurioCompatibilityUrl(url: URL): URL {
  const normalized = new URL(url);
  const path = normalized.pathname.replace(/\/+$/, '');
  if (/\/apis\/ccompat\/v\d+$/i.test(path)) {
    normalized.pathname = `${path}/`;
    return normalized;
  }
  if (/\/apis\/registry\/v\d+$/i.test(path)) {
    normalized.pathname = path.replace(/\/apis\/registry\/v\d+$/i, '/apis/ccompat/v7/');
  } else {
    normalized.pathname = `${path}/apis/ccompat/v7/`.replace(/^\/apis/, '/apis');
  }
  return normalized;
}

function ensureTrailingSlash(url: URL): string {
  return url.href.endsWith('/') ? url.href : `${url.href}/`;
}

function parseJsonSchema(source: string): JsonSchemaObject {
  let parsed: unknown;
  try {
    parsed = parseConnectJson(Buffer.from(source, 'utf8'));
  } catch (error) {
    throw new ConnectDataError('Schema Registry returned invalid JSON Schema text', { cause: error });
  }
  if (typeof parsed === 'string') return { type: parsed };
  if (!isRecord(parsed)) throw new ConnectDataError('Schema Registry JSON Schema must be a JSON object');
  return parsed;
}

function parseReferences(value: unknown): readonly RegistryReference[] {
  if (value === undefined) return [];
  if (!Array.isArray(value)) throw new ConnectDataError('Schema Registry JSON Schema references must be an array');
  return value.map((reference) => {
    if (!isRecord(reference) || typeof reference['name'] !== 'string' || typeof reference['subject'] !== 'string' ||
      typeof reference['version'] !== 'number' || !Number.isSafeInteger(reference['version']) || reference['version'] < 1) {
      throw new ConnectDataError('Schema Registry returned an invalid JSON Schema reference');
    }
    return { name: reference['name'], subject: reference['subject'], version: reference['version'] };
  });
}

function inlineJsonReferences(
  value: unknown,
  currentRoot: JsonSchemaObject,
  references: ReadonlyMap<string, JsonSchemaObject>,
  active: Set<string>,
  depth: number,
): unknown {
  if (depth > 64) throw new ConnectDataError('JSON Schema reference nesting exceeds the maximum depth');
  if (Array.isArray(value)) {
    return value.map((item) => inlineJsonReferences(item, currentRoot, references, active, depth + 1));
  }
  if (!isRecord(value)) return value;
  const reference = value['$ref'];
  if (typeof reference === 'string') {
    const separator = reference.indexOf('#');
    const referenceName = separator < 0 ? reference : reference.slice(0, separator);
    const fragment = separator < 0 ? '' : reference.slice(separator + 1);
    const targetRoot = referenceName.length === 0 ? currentRoot : references.get(referenceName);
    if (targetRoot === undefined) throw new ConnectDataError(`JSON Schema reference ${reference} was not resolved`);
    const target = fragment.length === 0 ? targetRoot : resolveJsonPointer(targetRoot, fragment);
    const key = `${referenceName}#${fragment}`;
    if (active.has(key)) throw new ConnectDataError(`JSON Schema contains a recursive reference ${reference}`);
    active.add(key);
    const inlined = inlineJsonReferences(target, targetRoot, references, active, depth + 1);
    active.delete(key);
    if (!isRecord(inlined)) return inlined;
    const siblings = Object.fromEntries(Object.entries(value).filter(([name]) => name !== '$ref'));
    return { ...inlined, ...inlineJsonReferences(siblings, currentRoot, references, active, depth + 1) as JsonSchemaObject };
  }
  return Object.fromEntries(Object.entries(value).map(([key, member]) => [
    key,
    inlineJsonReferences(member, currentRoot, references, active, depth + 1),
  ]));
}

function resolveJsonPointer(root: JsonSchemaObject, fragment: string): unknown {
  if (!fragment.startsWith('/')) throw new ConnectDataError(`JSON Schema fragment #${fragment} is not a JSON Pointer`);
  let value: unknown = root;
  for (const part of fragment.slice(1).split('/')) {
    const key = part.replace(/~1/g, '/').replace(/~0/g, '~');
    if (Array.isArray(value)) {
      const index = Number(key);
      if (!Number.isSafeInteger(index) || index < 0 || index >= value.length) {
        throw new ConnectDataError(`JSON Schema pointer #${fragment} does not resolve`);
      }
      value = value[index];
    } else if (isRecord(value) && Object.hasOwn(value, key)) {
      value = value[key];
    } else {
      throw new ConnectDataError(`JSON Schema pointer #${fragment} does not resolve`);
    }
  }
  return value;
}

function schemaIdBytes(id: number): Buffer {
  if (!Number.isSafeInteger(id) || id < 0 || id > 0xffff_ffff) {
    throw new ConnectDataError('Schema Registry schema ID must be an unsigned 32-bit integer');
  }
  const bytes = Buffer.allocUnsafe(5);
  bytes[0] = 0;
  bytes.writeUInt32BE(id, 1);
  return bytes;
}

function readSchemaId(value: unknown): number {
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0 || value > 0xffff_ffff) {
    throw new ConnectDataError('Schema Registry returned an invalid schema ID');
  }
  return value;
}

function registryError(body: string): string {
  try {
    const parsed = JSON.parse(body) as unknown;
    if (isRecord(parsed)) {
      const message = parsed['message'];
      const errorCode = parsed['error_code'];
      if (typeof message === 'string') return typeof errorCode === 'number' ? `${errorCode}: ${message}` : message;
    }
  } catch {
    // Preserve the response body below.
  }
  return body.length > 0 ? body.slice(0, 512) : 'empty response';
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

function readPositiveInteger(value: unknown, fallback: number, name: string): number {
  if (value === undefined) return fallback;
  const parsed = typeof value === 'string' && /^\d+$/.test(value) ? Number(value) : value;
  if (typeof parsed !== 'number' || !Number.isSafeInteger(parsed) || parsed < 1) {
    throw new ConnectDataError(`${name} must be a positive safe integer`);
  }
  return parsed;
}

function readOptionalInteger(value: unknown, name: string): number | undefined {
  if (value === undefined) return undefined;
  const parsed = value instanceof JsonNumber && value.isInteger ? Number(value.value) : value;
  if (typeof parsed !== 'number' || !Number.isSafeInteger(parsed)) {
    throw new ConnectDataError(`${name} must be an integer`);
  }
  return parsed;
}

function readDecimalFormat(value: unknown): JsonSchemaDecimalFormat {
  if (value === undefined || typeof value === 'string' && value.toUpperCase() === 'BASE64') return 'BASE64';
  if (typeof value === 'string' && value.toUpperCase() === 'NUMERIC') return 'NUMERIC';
  throw new ConnectDataError('decimal.format must be BASE64 or NUMERIC');
}

function optionalString(value: unknown, name: string): string | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'string' || value.trim().length === 0) throw new ConnectDataError(`${name} must be a non-empty string`);
  return value.trim();
}

function jsonNumber(value: unknown, name: string): number {
  if (value instanceof JsonNumber) {
    const number = Number(value.value);
    if (!Number.isFinite(number)) throw new ConnectDataError(`${name} is outside the supported number range`);
    return number;
  }
  if (typeof value === 'number' && Number.isFinite(value)) return value;
  if (typeof value === 'bigint') return Number(value);
  throw new ConnectDataError(`${name} must be a number`);
}

function jsonInteger(value: unknown, name: string): bigint {
  if (value instanceof JsonNumber && value.isInteger) return BigInt(value.value);
  if (typeof value === 'bigint') return value;
  if (typeof value === 'number' && Number.isSafeInteger(value)) return BigInt(value);
  throw new ConnectDataError(`${name} must be an integer`);
}

function jsonNumberText(value: unknown): string {
  if (value instanceof JsonNumber) return value.value;
  if (typeof value === 'bigint' || typeof value === 'number') return String(value);
  throw new ConnectDataError('JSON decimal must be a number');
}

function decimalScale(schema: Schema): number {
  const raw = schema.parameters['scale'] ?? '0';
  if (!/^-?\d+$/.test(raw)) throw new ConnectDataError('Decimal schema scale must be an integer');
  const scale = Number(raw);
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
  if (actualScale < targetScale) unscaled *= 10n ** BigInt(targetScale - actualScale);
  else if (actualScale > targetScale) {
    const divisor = 10n ** BigInt(actualScale - targetScale);
    if (unscaled % divisor !== 0n) throw new ConnectDataError('Decimal value exceeds the schema scale');
    unscaled /= divisor;
  }
  return bigIntToBytes(unscaled);
}

function decimalFromBytes(bytes: Uint8Array, scale: number): string {
  let unscaled = bytesToBigInt(bytes);
  const negative = unscaled < 0n;
  if (negative) unscaled = -unscaled;
  let digits = unscaled.toString();
  if (scale < 0) digits += '0'.repeat(-scale);
  else if (scale > 0) {
    digits = digits.padStart(scale + 1, '0');
    digits = `${digits.slice(0, -scale)}.${digits.slice(-scale)}`;
  }
  return `${negative && unscaled !== 0n ? '-' : ''}${digits}`;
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

function mapEntries(value: unknown): Array<[unknown, unknown]> {
  if (value instanceof Map) return [...value.entries()];
  if (isRecord(value)) return Object.entries(value);
  throw new ConnectDataError('Connect map values must be Map instances or plain objects');
}

function cloneDefault(schema: Schema, value: unknown): unknown {
  if (schema.type === 'struct' && value instanceof Struct && !schema.equals(value.schema)) {
    const result = new Struct(schema);
    for (const field of schema.fields) {
      if (value.has(field.name)) result.put(field.name, value.get(field.name));
    }
    return result;
  }
  return value;
}

function fieldIndex(schema: unknown, fallback: number): number {
  if (!isRecord(schema)) return fallback;
  const index = schema[CONNECT_INDEX];
  const parsed = index instanceof JsonNumber && index.isInteger ? Number(index.value) : index;
  return typeof parsed === 'number' && Number.isSafeInteger(parsed) ? parsed : fallback;
}

function isNullSchema(value: JsonSchemaObject): boolean {
  return value['type'] === 'null' || Array.isArray(value['type']) && value['type'].length === 1 && value['type'][0] === 'null';
}

function isRecord(value: unknown): value is JsonSchemaObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value) &&
    !(value instanceof Uint8Array) && !(value instanceof Date) && !(value instanceof Map) && !(value instanceof Struct);
}
