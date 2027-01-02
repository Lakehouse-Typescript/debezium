/// <reference lib="esnext.disposable" preserve="true" />
import * as protobuf from 'protobufjs';
import { ConnectDataError, RetriableConnectError, Schema, Struct, type SchemaFieldDefinition, type SchemaOptions } from './data.js';
import type { Converter, SchemaAndValue } from './converter.js';
import type { RecordHeader } from './record.js';

type ProtoRecord = Record<string, unknown>;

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

interface ProtoFieldDefinition {
  readonly type: string;
  readonly nested: readonly string[];
}

interface ProtobufFieldMetadata {
  readonly connectName: string;
  readonly connectType?: 'int8' | 'int16';
}

const DEFAULT_REQUEST_TIMEOUT_MS = 30_000;
const PROTO_KEYWORDS = new Set([
  'bool', 'bytes', 'double', 'enum', 'false', 'fixed32', 'fixed64', 'float', 'group', 'import', 'inf', 'int32',
  'int64', 'map', 'message', 'nan', 'oneof', 'option', 'optional', 'package', 'public', 'repeated', 'reserved',
  'returns', 'rpc', 'service', 'sfixed32', 'sfixed64', 'sint32', 'sint64', 'stream', 'string', 'syntax', 'to',
  'true', 'uint32', 'uint64', 'weak',
]);

/** Converts Connect records to Protobuf with Confluent Schema Registry framing. */
export class ProtobufConverter implements Converter {
  private registry: ProtobufSchemaRegistryClient | undefined;
  private isKey = false;
  private autoRegisterSchemas = true;
  private normalizeSchemas = false;
  private useDeprecatedFormat = false;
  private subjectNameStrategy: 'topic' | 'record' | 'topic-record' = 'topic';
  private intForEnums = false;
  private closed = false;

  configure(config: Readonly<Record<string, unknown>>, isKey: boolean): void {
    this.close();
    this.closed = false;
    this.isKey = isKey;
    this.autoRegisterSchemas = readBoolean(config['auto.register.schemas'], true, 'auto.register.schemas');
    this.normalizeSchemas = readBoolean(config['normalize.schemas'], false, 'normalize.schemas');
    this.useDeprecatedFormat = readBoolean(
      config['use.deprecated.format'] ?? config['protobuf.converter.use.deprecated.format'] ??
        config['protobuf.serializer.use.deprecated.format'],
      false,
      'protobuf.converter.use.deprecated.format',
    );
    this.intForEnums = readBoolean(config['int.for.enums'], false, 'int.for.enums');
    this.subjectNameStrategy = subjectStrategy(config['subject.name.strategy']);
    this.registry = new ProtobufSchemaRegistryClient(config);
  }

  fromConnectData(
    _topic: string,
    _schema: Schema | null,
    value: unknown,
    _headers?: readonly RecordHeader[],
  ): Uint8Array | null {
    if (value === null) return null;
    throw new ConnectDataError('Protobuf registry serialization is asynchronous; use fromConnectDataAsync');
  }

  async fromConnectDataAsync(
    topic: string,
    schema: Schema | null,
    value: unknown,
    _headers?: readonly RecordHeader[],
  ): Promise<Uint8Array | null> {
    if (this.closed) throw new ConnectDataError('Protobuf converter is closed');
    if (value === null) return null;
    const sourceSchema = schema ?? inferSchema(value, 'ConnectRecord');
    const { rootSchema, rootValue, rootTypeName, protoSource, connectWrapper } = prepareConnectValue(sourceSchema, value);
    const parsed = parseProto(protoSource);
    const type = parsed.root.lookupType(rootTypeName);
    const encodedValue = protoValueFromConnect(rootSchema, rootValue, type);
    let datum: Uint8Array;
    try {
      const message = type.fromObject(encodedValue);
      datum = type.encode(message).finish();
    } catch (error) {
      throw new ConnectDataError('Could not encode the Connect value as Protobuf', { cause: error });
    }
    const subject = subjectFor(topic, sourceSchema, rootTypeName, this.isKey, this.subjectNameStrategy);
    const id = await this.requireRegistry().register(subject, protoSource, {
      autoRegister: this.autoRegisterSchemas,
      normalize: this.normalizeSchemas,
    });
    const indexes = connectWrapper ? [0] : messageIndexesForType(parsed.root, type);
    return Buffer.concat([
      schemaIdBytes(id),
      messageIndexBytes(indexes, this.useDeprecatedFormat),
      Buffer.from(datum),
    ]);
  }

  toConnectData(_topic: string, value: Uint8Array | null): SchemaAndValue {
    if (value === null) return Object.freeze({ schema: null, value: null });
    throw new ConnectDataError('Protobuf registry deserialization is asynchronous; use toConnectDataAsync');
  }

  async toConnectDataAsync(topic: string, value: Uint8Array | null): Promise<SchemaAndValue> {
    if (this.closed) throw new ConnectDataError('Protobuf converter is closed');
    if (value === null) return Object.freeze({ schema: null, value: null });
    const bytes = Buffer.from(value);
    if (bytes.length < 6 || bytes[0] !== 0) {
      throw new ConnectDataError(`Protobuf record on ${topic} does not have a Confluent schema ID prefix`);
    }
    const id = bytes.readUInt32BE(1);
    const registrySchema = await this.requireRegistry().schemaById(id);
    if (registrySchema.schemaType !== undefined && registrySchema.schemaType !== 'PROTOBUF') {
      throw new ConnectDataError(`Schema Registry ID ${id} uses ${String(registrySchema.schemaType)}, not PROTOBUF`);
    }
    if (typeof registrySchema.schema !== 'string') {
      throw new ConnectDataError(`Schema Registry ID ${id} did not return a Protobuf schema`);
    }
    let indexes: readonly number[];
    let payloadOffset: number;
    try {
      ({ indexes, payloadOffset } = readMessageIndexes(bytes, this.useDeprecatedFormat));
    } catch (error) {
      throw new ConnectDataError(`Protobuf record on ${topic} has invalid message indexes`, { cause: error });
    }
    const root = await this.requireRegistry().rootFor(registrySchema);
    const type = typeAtIndexes(root, indexes, registrySchema.schema);
    try {
      const message = type.decode(bytes.subarray(payloadOffset));
      const plain = type.toObject(message, {
        longs: String,
        enums: this.intForEnums ? Number : String,
        bytes: Buffer,
        defaults: false,
        arrays: true,
        objects: true,
      });
      const schema = connectSchemaFromProto(type, this.intForEnums);
      const converted = connectValueFromProto(type, schema, plain, this.intForEnums);
      if (isConnectValueWrapper(type)) {
        const valueField = schema.field('value');
        if (valueField === undefined) throw new ConnectDataError('Generated Protobuf value wrapper is missing its value field');
        return Object.freeze({ schema: valueField.schema, value: converted.get('value') });
      }
      return Object.freeze({ schema, value: converted });
    } catch (error) {
      if (error instanceof ConnectDataError) throw error;
      throw new ConnectDataError(`Could not decode Protobuf data for Schema Registry ID ${id}`, { cause: error });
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

  private requireRegistry(): ProtobufSchemaRegistryClient {
    const registry = this.registry;
    if (registry === undefined || this.closed) throw new ConnectDataError('Protobuf converter is not configured');
    return registry;
  }
}

class ProtobufSchemaRegistryClient {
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
    const normalizeQuery = options.normalize ? '?normalize=true' : '';
    const response = await this.request<RegistrySchemaResponse>(`${endpoint}${normalizeQuery}`, {
      method: 'POST',
      headers: { 'content-type': 'application/vnd.schemaregistry.v1+json' },
      body: JSON.stringify({ schemaType: 'PROTOBUF', schema, references: [] }),
    });
    const id = readSchemaId(response.id);
    this.schemaIds.set(cacheKey, id);
    this.schemas.set(id, { id, schema, schemaType: 'PROTOBUF', references: [] });
    return id;
  }

  async schemaById(id: number): Promise<RegistrySchemaResponse> {
    const cached = this.schemas.get(id);
    if (cached !== undefined) return cached;
    const response = await this.request<RegistrySchemaResponse>(`/schemas/ids/${id}`);
    if (typeof response.schema !== 'string') {
      throw new ConnectDataError(`Schema Registry ID ${id} did not return a Protobuf schema`);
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

  async rootFor(schema: RegistrySchemaResponse): Promise<protobuf.Root> {
    if (typeof schema.schema !== 'string') throw new ConnectDataError('Protobuf schema text is missing');
    const root = new protobuf.Root();
    const parsedTexts = new Set<string>();
    const activeReferences = new Set<string>();
    const addSchema = async (current: RegistrySchemaResponse, depth: number): Promise<void> => {
      if (depth > 64) throw new ConnectDataError('Protobuf schema references exceed the maximum nesting depth');
      if (typeof current.schema !== 'string') throw new ConnectDataError('Protobuf schema reference has no schema text');
      for (const reference of parseReferences(current.references)) {
        const referenceKey = `${reference.subject}\n${reference.version}`;
        if (activeReferences.has(referenceKey)) throw new ConnectDataError('Protobuf schema references contain a cycle');
        activeReferences.add(referenceKey);
        const referencedSchema = await this.schemaByVersion(reference.subject, reference.version);
        if (referencedSchema.schemaType !== undefined && referencedSchema.schemaType !== 'PROTOBUF') {
          throw new ConnectDataError(`Referenced schema ${reference.subject} is not PROTOBUF`);
        }
        await addSchema(referencedSchema, depth + 1);
        activeReferences.delete(referenceKey);
      }
      if (parsedTexts.has(current.schema)) return;
      parsedTexts.add(current.schema);
      try {
        protobuf.parse(current.schema, root, { keepCase: true });
      } catch (error) {
        throw new ConnectDataError('Could not parse a registered Protobuf schema', { cause: error });
      }
    };
    await addSchema(schema, 0);
    addWellKnownTypes(root);
    try {
      root.resolveAll();
    } catch (error) {
      throw new ConnectDataError('Could not resolve a registered Protobuf schema', { cause: error });
    }
    return root;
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

function prepareConnectValue(schema: Schema, value: unknown): {
  readonly rootSchema: Schema;
  readonly rootValue: Struct;
  readonly rootTypeName: string;
  readonly protoSource: string;
  readonly connectWrapper: boolean;
} {
  let rootSchema: Schema;
  let rootValue: Struct;
  let connectWrapper = false;
  if (schema.type === 'struct') {
    rootSchema = schema;
    rootValue = asStruct(schema, value);
  } else {
    connectWrapper = true;
    rootSchema = Schema.struct([{ name: 'value', schema }], { name: 'debezium.connect.internal.ConnectValue' });
    rootValue = new Struct(rootSchema).put('value', value);
  }
  rootValue.validate();
  const fullName = schema.type === 'struct' ? schema.name ?? 'ConnectRecord' : 'debezium.connect.internal.ConnectValue';
  const { name, packageName } = splitProtoName(fullName);
  const nestedCounter = { next: 0 };
  const body = buildProtoMessage(rootSchema, name, nestedCounter, '');
  const protoSource = [
    'syntax = "proto3";',
    ...(packageName === undefined ? [] : [`package ${packageName};`]),
    body,
    '',
  ].join('\n');
  return {
    rootSchema,
    rootValue,
    rootTypeName: packageName === undefined ? name : `${packageName}.${name}`,
    protoSource,
    connectWrapper,
  };
}

function buildProtoMessage(schema: Schema, name: string, counter: { next: number }, indent = ''): string {
  if (schema.type !== 'struct') throw new ConnectDataError('Protobuf root messages must use a Connect struct schema');
  const fields: string[] = [];
  const nested: string[] = [];
  const usedNames = new Set<string>();
  for (const [index, field] of schema.fields.entries()) {
    const fieldId = index + 1;
    if (fieldId >= 19_000 && fieldId <= 19_999) throw new ConnectDataError('Protobuf field numbering overlaps the reserved range');
    const definition = protoFieldDefinition(field.schema, field.name, counter);
    const protoName = safeProtoFieldName(field.name, usedNames);
    const jsonName = protoJsonName(field.schema, field.name, protoName);
    fields.push(`${indent}  ${definition.type} ${protoName} = ${fieldId}${jsonName === undefined ? '' : ` [json_name = ${JSON.stringify(jsonName)}]`};`);
    nested.push(...definition.nested);
  }
  const encodedSchemaName = schema.name === undefined
    ? undefined
    : Buffer.from(schema.name, 'utf8').toString('base64url');
  return [
    ...(encodedSchemaName === undefined ? [] : [`${indent}// connect-schema-name-base64: ${encodedSchemaName}`]),
    `${indent}message ${name} {`,
    ...fields,
    ...nested.map((message) => indentBlock(message, `${indent}  `)),
    `${indent}}`,
  ].join('\n');
}

function protoFieldDefinition(schema: Schema, fieldName: string, counter: { next: number }): ProtoFieldDefinition {
  if (schema.type === 'array') {
    if (schema.valueSchema!.optional) throw new ConnectDataError(`Protobuf repeated field ${fieldName} cannot contain null elements`);
    if (schema.valueSchema!.type === 'array' || schema.valueSchema!.type === 'map') {
      throw new ConnectDataError(`Protobuf repeated field ${fieldName} cannot contain nested collections`);
    }
    const item = protoScalarOrMessage(schema.valueSchema!, counter);
    return { type: `repeated ${item.type}`, nested: item.nested };
  }
  if (schema.type === 'map') {
    const keyType = protoMapKeyType(schema.keySchema!);
    if (schema.valueSchema!.optional || schema.valueSchema!.type === 'array' || schema.valueSchema!.type === 'map') {
      throw new ConnectDataError(`Protobuf map field ${fieldName} must have a non-null scalar or message value`);
    }
    const item = protoScalarOrMessage(schema.valueSchema!, counter);
    return { type: `map<${keyType}, ${item.type}>`, nested: item.nested };
  }
  const item = protoScalarOrMessage(schema, counter);
  const optional = schema.optional && item.type !== 'message' ? 'optional ' : '';
  return { type: `${optional}${item.type === 'message' ? item.name : item.type}`, nested: item.nested };
}

function safeProtoFieldName(name: string, usedNames: Set<string>): string {
  let candidate = name.replace(/[^A-Za-z0-9_]/g, '_');
  if (candidate.length === 0) candidate = 'field';
  if (/^[0-9]/.test(candidate)) candidate = `x${candidate}`;
  if (PROTO_KEYWORDS.has(candidate)) candidate = `field_${candidate}`;
  const base = candidate;
  let suffix = 1;
  while (usedNames.has(candidate)) candidate = `${base}_${suffix++}`;
  usedNames.add(candidate);
  return candidate;
}

function protoJsonName(schema: Schema, connectName: string, protoName: string): string | undefined {
  const metadata: string[] = [];
  if (schema.type === 'int8') metadata.push('__int8:');
  else if (schema.type === 'int16') metadata.push('__int16:');
  if (connectName !== protoName) metadata.push('__raw:');
  return metadata.length === 0 ? undefined : `${metadata.join('')}${connectName}`;
}

function protobufFieldMetadata(field: protobuf.Field): ProtobufFieldMetadata {
  const encodedName = typeof field.options?.['json_name'] === 'string'
    ? field.options['json_name'] as string
    : field.name;
  let connectType: 'int8' | 'int16' | undefined;
  let connectName = encodedName;
  if (connectName.startsWith('__int8:')) {
    connectType = 'int8';
    connectName = connectName.slice('__int8:'.length);
  } else if (connectName.startsWith('__int16:')) {
    connectType = 'int16';
    connectName = connectName.slice('__int16:'.length);
  }
  if (connectName.startsWith('__raw:')) connectName = connectName.slice('__raw:'.length);
  return { connectName, ...(connectType === undefined ? {} : { connectType }) };
}

function protoScalarOrMessage(schema: Schema, counter: { next: number }): {
  readonly type: string;
  readonly name?: string;
  readonly nested: readonly string[];
} {
  switch (schema.type) {
    case 'int8':
    case 'int16':
    case 'int32': return { type: 'int32', nested: [] };
    case 'int64': return { type: 'int64', nested: [] };
    case 'float32': return { type: 'float', nested: [] };
    case 'float64': return { type: 'double', nested: [] };
    case 'boolean': return { type: 'bool', nested: [] };
    case 'string': return { type: 'string', nested: [] };
    case 'bytes': return { type: 'bytes', nested: [] };
    case 'struct': {
      const name = `ConnectNested${counter.next++}`;
      return { type: 'message', name, nested: [buildProtoMessage(schema, name, counter)] };
    }
    case 'array':
    case 'map':
      throw new ConnectDataError('Nested Protobuf collection types are not supported');
  }
}

function protoValueFromConnect(schema: Schema, value: unknown, type: protobuf.Type): ProtoRecord {
  if (!(value instanceof Struct)) throw new ConnectDataError('Protobuf Connect records require Struct values');
  const result: ProtoRecord = {};
  for (const field of schema.fields) {
    const protoField = type.fieldsArray.find((candidate) => protobufFieldMetadata(candidate).connectName === field.name);
    if (protoField === undefined) throw new ConnectDataError(`Generated Protobuf schema is missing Connect field ${field.name}`);
    const member = value.has(field.name)
      ? value.get(field.name)
      : field.schema.hasDefaultValue ? field.schema.defaultValue : null;
    if (member === null) continue;
    result[protoField.name] = protoFieldValue(field.schema, member, protoField);
  }
  return result;
}

function protoFieldValue(schema: Schema, value: unknown, protoField: protobuf.Field): unknown {
  if (value === null) return null;
  schema.validate(value);
  switch (schema.type) {
    case 'int64': return toBigInt(value, 'Connect int64').toString();
    case 'bytes': return Buffer.from(value as Uint8Array);
    case 'array': return (value as readonly unknown[]).map((member) => protoFieldValue(schema.valueSchema!, member, protoField));
    case 'map': {
      const entries = value instanceof Map ? [...value.entries()] : Object.entries(value as ProtoRecord);
      return Object.fromEntries(entries.map(([key, member]) => [String(key), protoFieldValue(schema.valueSchema!, member, protoField)]));
    }
    case 'struct': {
      if (!(protoField.resolvedType instanceof protobuf.Type)) {
        throw new ConnectDataError(`Generated Protobuf field ${protoField.name} is not a message`);
      }
      return protoValueFromConnect(schema, value, protoField.resolvedType);
    }
    default: return value;
  }
}

function connectSchemaFromProto(type: protobuf.Type, intForEnums: boolean): Schema {
  const fields: SchemaFieldDefinition[] = type.fieldsArray.map((field) => ({
    name: protobufFieldMetadata(field).connectName,
    schema: connectSchemaForProtoField(field, intForEnums),
  }));
  return Schema.struct(fields, { name: schemaNameForProto(type) });
}

function schemaNameForProto(type: protobuf.Type): string {
  const metadata = type.comment?.match(/(?:^|\n)\s*connect-schema-name-base64:\s*([A-Za-z0-9_-]+)/)?.[1];
  if (metadata !== undefined) {
    const name = Buffer.from(metadata, 'base64url').toString('utf8');
    if (name.length > 0) return name;
  }
  return type.fullName.replace(/^\./, '');
}

function isConnectValueWrapper(type: protobuf.Type): boolean {
  return type.fullName.replace(/^\./, '') === 'debezium.connect.internal.ConnectValue' &&
    type.fieldsArray.length === 1 && type.fieldsArray[0]?.name === 'value';
}

function connectSchemaForProtoField(field: protobuf.Field, intForEnums: boolean): Schema {
  if (field instanceof protobuf.MapField) {
    const key = primitiveProtoSchema(field.keyType, undefined, intForEnums);
    const value = protoBaseSchema(field, intForEnums);
    return Schema.map(key, value);
  }
  if (field.repeated) return Schema.array(protoBaseSchema(field, intForEnums));
  const options: SchemaOptions = {
    optional: field.resolvedType instanceof protobuf.Type || (field.hasPresence && field.optional && !field.required),
    ...(field.options?.['default'] === undefined ? {} : { defaultValue: field.defaultValue }),
  };
  const typeSchema = protoBaseSchema(field, intForEnums);
  return withSchemaOptions(typeSchema, options);
}

function protoBaseSchema(field: protobuf.Field, intForEnums: boolean): Schema {
  const metadata = protobufFieldMetadata(field);
  if (metadata.connectType !== undefined) return Schema.primitive(metadata.connectType);
  const resolved = field.resolvedType;
  if (resolved instanceof protobuf.Type) {
    return Schema.struct(resolved.fieldsArray.map((nestedField) => ({
      name: protobufFieldMetadata(nestedField).connectName,
      schema: connectSchemaForProtoField(nestedField, intForEnums),
    })), { name: resolved.fullName.replace(/^\./, '') });
  }
  if (resolved instanceof protobuf.Enum) {
    return Schema.primitive(intForEnums ? 'int32' : 'string', {
      ...(resolved.fullName === undefined ? {} : { name: resolved.fullName.replace(/^\./, '') }),
    });
  }
  return primitiveProtoSchema(field.type, field.resolvedType, intForEnums);
}

function primitiveProtoSchema(
  typeName: string,
  resolved: protobuf.ReflectionObject | null | undefined,
  intForEnums: boolean,
): Schema {
  if (resolved instanceof protobuf.Enum) {
    return Schema.primitive(intForEnums ? 'int32' : 'string', {
      ...(resolved.fullName === undefined ? {} : { name: resolved.fullName.replace(/^\./, '') }),
    });
  }
  switch (typeName) {
    case 'int32':
    case 'sint32':
    case 'sfixed32': return Schema.INT32_SCHEMA;
    case 'uint32':
    case 'fixed32': return Schema.INT64_SCHEMA;
    case 'int64':
    case 'sint64':
    case 'sfixed64':
    case 'uint64':
    case 'fixed64': return Schema.INT64_SCHEMA;
    case 'float': return Schema.FLOAT32_SCHEMA;
    case 'double': return Schema.FLOAT64_SCHEMA;
    case 'bool': return Schema.BOOLEAN_SCHEMA;
    case 'string': return Schema.STRING_SCHEMA;
    case 'bytes': return Schema.BYTES_SCHEMA;
    default: throw new ConnectDataError(`Protobuf field type ${typeName} is not supported by Connect`);
  }
}

function connectValueFromProto(
  type: protobuf.Type,
  schema: Schema,
  value: ProtoRecord,
  intForEnums: boolean,
): Struct {
  const result = new Struct(schema);
  for (const field of type.fieldsArray) {
    const metadata = protobufFieldMetadata(field);
    const connectField = schema.field(metadata.connectName);
    if (connectField === undefined) continue;
    const raw = value[field.name];
    const decoded = protoValueToConnect(field, connectField.schema, raw, intForEnums);
    result.put(metadata.connectName, decoded);
  }
  return result;
}

function protoValueToConnect(
  field: protobuf.Field,
  schema: Schema,
  value: unknown,
  intForEnums: boolean,
): unknown {
  if (value === undefined || value === null) {
    if (schema.optional) return null;
    if (schema.hasDefaultValue) return schema.defaultValue;
    if (field.repeated) return [];
    if (field.map) return new Map();
    return protoDefault(field, intForEnums);
  }
  if (field instanceof protobuf.MapField) {
    const members = value as ProtoRecord;
    return new Map(Object.entries(members).map(([key, member]) => [
      protoMapKeyFromString(field.keyType, key),
      protoScalarValueToConnect(field, schema.valueSchema!, member, intForEnums),
    ]));
  }
  if (field.repeated) {
    return (value as readonly unknown[]).map((member) => protoScalarValueToConnect(field, schema.valueSchema!, member, intForEnums));
  }
  return protoScalarValueToConnect(field, schema, value, intForEnums);
}

function protoScalarValueToConnect(
  field: protobuf.Field,
  schema: Schema,
  value: unknown,
  intForEnums: boolean,
): unknown {
  const resolved = field.resolvedType;
  if (resolved instanceof protobuf.Type && schema.type === 'struct') {
    return connectValueFromProto(resolved, schema, value as ProtoRecord, intForEnums);
  }
  if (resolved instanceof protobuf.Enum && intForEnums) return Number(value);
  if (schema.type === 'int64') return toBigInt(value, `Protobuf ${field.name}`);
  if (schema.type === 'bytes') return Buffer.from(value as Uint8Array);
  return value;
}

function protoDefault(field: protobuf.Field, intForEnums: boolean): unknown {
  if (field.repeated) return [];
  if (field.map) return new Map();
  if (field.resolvedType instanceof protobuf.Type) return null;
  if (field.resolvedType instanceof protobuf.Enum) {
    const first = Object.entries(field.resolvedType.values).sort((left, right) => left[1] - right[1])[0];
    if (first === undefined) return intForEnums ? 0 : '';
    return intForEnums ? first[1] : first[0];
  }
  switch (field.type) {
    case 'bool': return false;
    case 'string': return '';
    case 'bytes': return Buffer.alloc(0);
    case 'float':
    case 'double': return 0;
    case 'int64':
    case 'sint64':
    case 'sfixed64':
    case 'uint64':
    case 'fixed64': return 0n;
    default: return 0;
  }
}

function withSchemaOptions(schema: Schema, options: SchemaOptions): Schema {
  const merged: SchemaOptions = {
    optional: options.optional ?? schema.optional,
    parameters: schema.parameters,
    ...(schema.name === undefined ? {} : { name: schema.name }),
    ...(schema.version === undefined ? {} : { version: schema.version }),
    ...(schema.doc === undefined ? {} : { doc: schema.doc }),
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

function protoMapKeyType(schema: Schema): string {
  if (schema.optional || schema.hasDefaultValue) throw new ConnectDataError('Protobuf map keys cannot be optional or defaulted');
  switch (schema.type) {
    case 'int8':
    case 'int16':
    case 'int32': return 'int32';
    case 'int64': return 'int64';
    case 'boolean': return 'bool';
    case 'string': return 'string';
    default: throw new ConnectDataError(`Connect ${schema.type} cannot be used as a Protobuf map key`);
  }
}

function protoMapKeyFromString(typeName: string, value: string): unknown {
  if (typeName === 'bool') return value === 'true';
  if (typeName === 'int64') return toBigInt(value, 'Protobuf map key');
  if (typeName === 'int32' || typeName === 'uint32' || typeName === 'sint32' || typeName === 'fixed32' || typeName === 'sfixed32') {
    const number = Number(value);
    if (!Number.isInteger(number)) throw new ConnectDataError('Protobuf map key is not an integer');
    return number;
  }
  return value;
}

function messageIndexesForType(root: protobuf.Root, type: protobuf.Type): readonly number[] {
  const indexes: number[] = [];
  let current: protobuf.Type | protobuf.Namespace = type;
  while (current instanceof protobuf.Type || current instanceof protobuf.Namespace) {
    const parent = current.parent;
    if (parent === null || parent === undefined) break;
    const siblings = parent.nestedArray.filter((candidate) => candidate instanceof protobuf.Type);
    indexes.push(siblings.indexOf(current as protobuf.Type));
    if (parent instanceof protobuf.Type) current = parent;
    else break;
  }
  indexes.reverse();
  if (indexes.length === 0 || indexes.some((index) => index < 0)) {
    throw new ConnectDataError(`Could not determine the Protobuf message index for ${type.fullName}`);
  }
  void root;
  return indexes;
}

function typeAtIndexes(root: protobuf.Root, indexes: readonly number[], schemaText: string): protobuf.Type {
  let namespace: protobuf.Namespace = root;
  const parsed = protobuf.parse(schemaText, { keepCase: true });
  if (parsed.package !== undefined) {
    const pkg = root.lookup(parsed.package);
    if (!(pkg instanceof protobuf.Namespace)) throw new ConnectDataError(`Protobuf package ${parsed.package} was not found`);
    namespace = pkg;
  }
  let current: protobuf.Type | undefined;
  for (const index of indexes) {
    const container: protobuf.Namespace = current ?? namespace;
    const messages = container.nestedArray.filter((candidate) => candidate instanceof protobuf.Type);
    const selected = messages[index];
    if (!(selected instanceof protobuf.Type)) {
      throw new ConnectDataError(`Protobuf message index ${index} is outside the schema's message list`);
    }
    current = selected;
  }
  if (current === undefined) throw new ConnectDataError('Protobuf message index list is empty');
  return current;
}

function messageIndexBytes(indexes: readonly number[], deprecated: boolean): Buffer {
  if (indexes.length === 1 && indexes[0] === 0) return Buffer.from([0]);
  const bytes = [...writeVarint(indexes.length, deprecated)];
  for (const index of indexes) bytes.push(...writeVarint(index, deprecated));
  return Buffer.from(bytes);
}

function readMessageIndexes(bytes: Buffer, deprecated: boolean): { readonly indexes: readonly number[]; readonly payloadOffset: number } {
  let offset = 5;
  const first = readVarint(bytes, offset);
  offset += first.bytes;
  let count = decodeIndex(first.value, deprecated);
  if (count === 0) return { indexes: [0], payloadOffset: offset };
  if (count < 1 || count > 64) throw new ConnectDataError('Protobuf message index count is invalid');
  const indexes: number[] = [];
  for (let index = 0; index < count; index++) {
    const encoded = readVarint(bytes, offset);
    offset += encoded.bytes;
    const messageIndex = decodeIndex(encoded.value, deprecated);
    if (messageIndex < 0) throw new ConnectDataError('Protobuf message index is negative');
    indexes.push(messageIndex);
  }
  return { indexes, payloadOffset: offset };
}

function writeVarint(value: number, deprecated: boolean): readonly number[] {
  let encoded = BigInt(deprecated ? value : zigZagEncode(value));
  const result: number[] = [];
  while (encoded > 0x7fn) {
    result.push(Number((encoded & 0x7fn) | 0x80n));
    encoded >>= 7n;
  }
  result.push(Number(encoded));
  return result;
}

function readVarint(bytes: Buffer, offset: number): { readonly value: number; readonly bytes: number } {
  let result = 0n;
  let shift = 0n;
  for (let index = 0; index < 10; index++) {
    if (offset + index >= bytes.length) throw new ConnectDataError('Protobuf message index is truncated');
    const value = bytes[offset + index]!;
    result |= BigInt(value & 0x7f) << shift;
    if ((value & 0x80) === 0) {
      if (result > BigInt(Number.MAX_SAFE_INTEGER)) throw new ConnectDataError('Protobuf message index exceeds the supported range');
      return { value: Number(result), bytes: index + 1 };
    }
    shift += 7n;
  }
  throw new ConnectDataError('Protobuf message index varint is too long');
}

function zigZagEncode(value: number): number {
  return value >= 0 ? value * 2 : -value * 2 - 1;
}

function zigZagDecode(value: number): number {
  return value % 2 === 0 ? value / 2 : -(value + 1) / 2;
}

function decodeIndex(value: number, deprecated: boolean): number {
  return deprecated ? value : zigZagDecode(value);
}

function schemaIdBytes(id: number): Buffer {
  const bytes = Buffer.allocUnsafe(5);
  bytes[0] = 0;
  bytes.writeUInt32BE(id, 1);
  return bytes;
}

function parseProto(source: string): protobuf.IParserResult {
  try {
    const parsed = protobuf.parse(source, { keepCase: true });
    parsed.root.resolveAll();
    return parsed;
  } catch (error) {
    throw new ConnectDataError('Could not parse the generated Protobuf schema', { cause: error });
  }
}

function addWellKnownTypes(root: protobuf.Root): void {
  const common = protobuf.common as unknown as Record<string, unknown>;
  for (const [fileName, declaration] of Object.entries(common)) {
    if (!fileName.startsWith('google/protobuf/') || !fileName.endsWith('.proto') || !isRecord(declaration)) continue;
    if (root.lookup('google.protobuf') === null) root.define('google.protobuf');
    try {
      root.addJSON(declaration as unknown as { [key: string]: protobuf.AnyNestedObject });
    } catch (error) {
      if (!(error instanceof Error) || !/duplicate name/i.test(error.message)) {
        throw new ConnectDataError(`Could not load Protobuf well-known type ${fileName}`, { cause: error });
      }
    }
  }
}

function inferSchema(value: unknown, name: string): Schema {
  if (typeof value === 'string') return Schema.STRING_SCHEMA;
  if (typeof value === 'boolean') return Schema.BOOLEAN_SCHEMA;
  if (typeof value === 'bigint') return Schema.INT64_SCHEMA;
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) throw new ConnectDataError('Protobuf numbers must be finite');
    if (Number.isInteger(value) && Number.isSafeInteger(value)) {
      return value >= -2_147_483_648 && value <= 2_147_483_647 ? Schema.INT32_SCHEMA : Schema.INT64_SCHEMA;
    }
    return Schema.FLOAT64_SCHEMA;
  }
  if (value instanceof Uint8Array) return Schema.BYTES_SCHEMA;
  if (Array.isArray(value)) {
    if (value.length === 0) throw new ConnectDataError('Protobuf cannot infer an array schema from an empty array');
    return Schema.array(inferSchema(value[0], `${name}Item`));
  }
  if (value instanceof Map) {
    const first = value.values().next();
    if (first.done) throw new ConnectDataError('Protobuf cannot infer a map schema from an empty map');
    return Schema.map(Schema.STRING_SCHEMA, inferSchema(first.value, `${name}Value`));
  }
  if (isRecord(value)) {
    return Schema.struct(Object.entries(value).map(([field, member]) => ({
      name: field,
      schema: member === null ? Schema.STRING_SCHEMA.withOptional() : inferSchema(member, `${name}${field}`),
    })), { name });
  }
  throw new ConnectDataError(`Protobuf cannot infer a Connect schema for ${typeof value}`);
}

function asStruct(schema: Schema, value: unknown): Struct {
  if (value instanceof Struct) return value;
  if (!isRecord(value)) throw new ConnectDataError('A Protobuf record value must be a Struct or plain object');
  const struct = new Struct(schema);
  for (const field of schema.fields) {
    if (Object.hasOwn(value, field.name)) struct.put(field.name, value[field.name]);
  }
  return struct;
}

function subjectFor(
  topic: string,
  schema: Schema,
  fullName: string,
  isKey: boolean,
  strategy: 'topic' | 'record' | 'topic-record',
): string {
  if (strategy === 'topic') return `${topic}-${isKey ? 'key' : 'value'}`;
  const name = schema.name ?? fullName;
  return strategy === 'record' ? name : `${topic}-${name}`;
}

function subjectStrategy(value: unknown): 'topic' | 'record' | 'topic-record' {
  const strategy = value === undefined ? 'topic' : optionalString(value, 'subject.name.strategy');
  if (strategy === 'topic' || strategy === 'io.confluent.kafka.serializers.subject.TopicNameStrategy') return 'topic';
  if (strategy === 'record' || strategy === 'io.confluent.kafka.serializers.subject.RecordNameStrategy') return 'record';
  if (strategy === 'topic-record' || strategy === 'io.confluent.kafka.serializers.subject.TopicRecordNameStrategy') return 'topic-record';
  throw new ConnectDataError(`Protobuf subject.name.strategy ${strategy} is not supported`);
}

function splitProtoName(fullName: string): { readonly name: string; readonly packageName?: string } {
  const parts = fullName.split('.');
  const rawName = parts.pop();
  if (rawName === undefined || rawName.length === 0) throw new ConnectDataError('Protobuf message name is empty');
  const name = safeProtoFieldName(rawName, new Set());
  const packageParts = parts.map((part) => {
    if (part.length === 0) throw new ConnectDataError(`Connect schema name ${fullName} contains an empty package segment`);
    return safeProtoFieldName(part, new Set());
  });
  return { name, ...(packageParts.length === 0 ? {} : { packageName: packageParts.join('.') }) };
}

function parseReferences(value: unknown): readonly RegistryReference[] {
  if (value === undefined) return [];
  if (!Array.isArray(value)) throw new ConnectDataError('Schema Registry Protobuf references must be an array');
  return value.map((reference) => {
    if (!isRecord(reference) || typeof reference['name'] !== 'string' || typeof reference['subject'] !== 'string' ||
      typeof reference['version'] !== 'number' || !Number.isSafeInteger(reference['version']) || reference['version'] < 1) {
      throw new ConnectDataError('Schema Registry returned an invalid Protobuf reference');
    }
    return {
      name: reference['name'],
      subject: reference['subject'],
      version: reference['version'],
    };
  });
}

function registryUrls(config: Readonly<Record<string, unknown>>): readonly URL[] {
  const confluent = optionalString(config['schema.registry.url'], 'schema.registry.url');
  const apicurio = optionalString(config['apicurio.registry.url'], 'apicurio.registry.url');
  const configured = confluent ?? apicurio;
  if (configured === undefined) throw new ConnectDataError('Protobuf converter requires schema.registry.url or apicurio.registry.url');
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
  const compatibilityApi = '/apis/ccompat/v7';
  const normalizedPath = pathname.replace(/\/+$/, '');
  const registryIndex = normalizedPath.indexOf('/apis/registry/v3');
  if (registryIndex >= 0) return `${normalizedPath.slice(0, registryIndex)}${compatibilityApi}`;
  if (normalizedPath.endsWith(compatibilityApi)) return normalizedPath;
  return `${normalizedPath}${compatibilityApi}`;
}

function ensureTrailingSlash(url: URL): string {
  return url.href.endsWith('/') ? url.href : `${url.href}/`;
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

function readSchemaId(value: unknown): number {
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0 || value > 0xffff_ffff) {
    throw new ConnectDataError('Schema Registry response contains an invalid schema ID');
  }
  return value;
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

function optionalString(value: unknown, name: string): string | undefined {
  if (value === undefined || value === null) return undefined;
  if (typeof value !== 'string' || value.trim().length === 0) throw new ConnectDataError(`${name} must be a non-empty string`);
  return value.trim();
}

function toBigInt(value: unknown, name: string): bigint {
  if (typeof value === 'bigint') return value;
  if (typeof value === 'number' && Number.isSafeInteger(value)) return BigInt(value);
  if (typeof value === 'string' && /^-?\d+$/.test(value)) return BigInt(value);
  throw new ConnectDataError(`${name} must be an exact integer`);
}

function indentBlock(value: string, prefix: string): string {
  return value.split('\n').map((line) => `${prefix}${line}`).join('\n');
}

function isRecord(value: unknown): value is ProtoRecord {
  if (typeof value !== 'object' || value === null || Array.isArray(value) || value instanceof Uint8Array) return false;
  const prototype = Object.getPrototypeOf(value) as unknown;
  return prototype === Object.prototype || prototype === null;
}
