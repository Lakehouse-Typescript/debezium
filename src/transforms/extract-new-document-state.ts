/// <reference lib="esnext.disposable" preserve="true" />
import {
  BSONRegExp,
  BSONSymbol,
  Binary,
  Code,
  Decimal128,
  Double,
  EJSON,
  Int32,
  Long,
  MaxKey,
  MinKey,
  ObjectId,
  Timestamp,
} from 'bson';
import { ConnectDataError, Schema, Struct, type SchemaFieldDefinition, type SchemaOptions } from '../connect/data.js';
import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';
import { Envelope } from '../connect/envelope.js';
import { ExtractNewRecordState } from './extract-new-record-state.js';

type ArrayEncoding = 'array' | 'document';
type BsonTimestampHandlingMode = 'connect' | 'struct';
type FieldNameAdjustmentMode = 'none' | 'avro' | 'avro_unicode';

interface MongoTransformOptions {
  readonly arrayEncoding: ArrayEncoding;
  readonly timestampMode: BsonTimestampHandlingMode;
  readonly flattenStruct: boolean;
  readonly flattenDelimiter: string;
  readonly rewriteTombstoneDeletesWithId: boolean;
  readonly deleteMode: string;
  readonly fieldNameAdjustmentMode: FieldNameAdjustmentMode;
}

interface ConvertedDocument {
  readonly schema: Schema;
  readonly value: Struct;
}

export interface ConvertedMongoDocumentPair {
  readonly schema: Schema;
  readonly before: Struct | null;
  readonly after: Struct | null;
}

const TIMESTAMP_SCHEMA_NAME = 'org.apache.kafka.connect.data.Timestamp';
const BSON_TIMESTAMP_SCHEMA_NAME = 'io.debezium.mongodb.timestamp';
const REGEX_SCHEMA_NAME = 'io.debezium.mongodb.regex';

export class ExtractNewDocumentState<R extends ConnectRecord<R>> implements Transformation<R> {
  private unwrap: ExtractNewRecordState<R>;
  private options: MongoTransformOptions = defaultOptions();

  constructor(config: Readonly<Record<string, unknown>> = {}) {
    this.unwrap = new ExtractNewRecordState<R>();
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    this.unwrap.configure(config);
    const arrayEncoding = readEnum(config['array.encoding'], 'array', ['array', 'document'], 'array.encoding');
    const timestampMode = readEnum(
      config['bson.timestamp.handling.mode'],
      'connect',
      ['connect', 'struct'],
      'bson.timestamp.handling.mode',
    );
    const deleteMode = readEnum(
      config['delete.tombstone.handling.mode'],
      'tombstone',
      ['drop', 'tombstone', 'rewrite', 'rewrite-with-tombstone', 'delete-to-tombstone'],
      'delete.tombstone.handling.mode',
    );
    const fieldNameAdjustmentMode = readEnum(
      config['field.name.adjustment.mode'],
      'none',
      ['none', 'avro', 'avro_unicode'],
      'field.name.adjustment.mode',
    );
    this.options = Object.freeze({
      arrayEncoding,
      timestampMode,
      flattenStruct: readBoolean(config['flatten.struct'], false, 'flatten.struct'),
      flattenDelimiter: readString(config['flatten.struct.delimiter'], '_', 'flatten.struct.delimiter'),
      rewriteTombstoneDeletesWithId: readBoolean(
        config['delete.tombstone.handling.mode.rewrite-with-id'],
        false,
        'delete.tombstone.handling.mode.rewrite-with-id',
      ),
      deleteMode,
      fieldNameAdjustmentMode,
    });
  }

  apply(record: R): R | null {
    if (record.value === null) {
      const key = this.convertKey(record);
      if (key === null) return this.unwrap.apply(record);
      return this.unwrap.apply(record.newRecord(
        record.topic,
        record.kafkaPartition,
        key.schema,
        key.value,
        record.valueSchema,
        null,
        record.timestamp,
        record.headers,
      ));
    }

    if (!(record.value instanceof Struct) ||
      !Envelope.isEnvelopeSchema(record.valueSchema ?? record.value.schema)) return record;
    const key = this.convertKey(record);
    if (key === null) return record;

    const envelope = record.value;
    if (envelope.schema.field('after') === undefined || envelope.schema.field('before') === undefined) return record;
    const afterValue = envelope.get('after');
    const beforeValue = envelope.get('before');
    const updateDescriptionField = envelope.schema.field('updateDescription');
    const updateDescriptionValue = updateDescriptionField === undefined ? null : envelope.get('updateDescription');
    const updateDescription = asStruct(updateDescriptionValue);
    if (updateDescriptionValue !== null && updateDescription === null) {
      throw new ConnectDataError('MongoDB updateDescription must be a struct');
    }
    const isDelete = afterValue === null && updateDescriptionValue === null;

    let document: Record<string, unknown>;
    if (isDelete) {
      document = beforeValue === null ? {} : parseMongoDocument(beforeValue, 'before');
      if (this.isRewriteMode() && this.options.rewriteTombstoneDeletesWithId &&
        !Object.hasOwn(document, '_id') && key.id !== undefined) {
        document._id = key.id;
      }
    } else if (afterValue !== null) {
      document = parseMongoDocument(afterValue, 'after');
      applyRemovedFields(document, updateDescriptionValue);
    } else {
      document = beforeValue === null ? {} : parseMongoDocument(beforeValue, 'before');
      const updatedFields = updateDescription?.get('updatedFields');
      if (typeof updatedFields === 'string') {
        Object.assign(document, parseMongoDocument(updatedFields, 'updateDescription.updatedFields'));
      }
      for (const removed of readStringArray(updateDescription?.get('removedFields'))) document[removed] = null;
      if (!Object.hasOwn(document, '_id') && key.id !== undefined) document._id = key.id;
    }

    const schemaName = outputSchemaName(record, this.options.fieldNameAdjustmentMode);
    const converted = convertDocument(document, schemaName, this.options, false);
    const envelopeSchema = normalizedEnvelopeSchema(envelope.schema, converted.schema);
    const normalizedEnvelope = new Struct(envelopeSchema);
    for (const field of envelope.schema.fields) {
      if (field.name === 'before') normalizedEnvelope.put('before', isDelete ? converted.value : null);
      else if (field.name === 'after') normalizedEnvelope.put('after', isDelete ? null : converted.value);
      else normalizedEnvelope.put(field.name, envelope.get(field.name));
    }
    normalizedEnvelope.validate();

    let transformed = this.unwrap.apply(record.newRecord(
      record.topic,
      record.kafkaPartition,
      key.schema,
      key.value,
      envelopeSchema,
      normalizedEnvelope,
      record.timestamp,
      record.headers,
    ));
    if (transformed === null) return null;

    if (transformed.value instanceof Struct && transformed.valueSchema?.type === 'struct') {
      let value = transformed.value;
      let valueSchema = transformed.valueSchema;
      if (this.options.flattenStruct) {
        const flattened = flattenStruct(value, valueSchema, this.options.flattenDelimiter);
        value = flattened.value;
        valueSchema = flattened.schema;
      }
      if (valueSchema.optional) {
        const requiredSchema = valueSchema.withOptional(false);
        value = copyStruct(value, requiredSchema);
        valueSchema = requiredSchema;
      }
      if (value !== transformed.value || valueSchema !== transformed.valueSchema) {
        transformed = transformed.newRecord(
          transformed.topic,
          transformed.kafkaPartition,
          transformed.keySchema,
          transformed.key,
          valueSchema,
          value,
          transformed.timestamp,
          transformed.headers,
        );
      }
    } else if (transformed.value === null && transformed.valueSchema !== null &&
      this.options.deleteMode === 'tombstone') {
      transformed = transformed.newRecord(
        transformed.topic,
        transformed.kafkaPartition,
        transformed.keySchema,
        transformed.key,
        null,
        null,
        transformed.timestamp,
        transformed.headers,
      );
    }
    return transformed;
  }

  close(): void {
    this.unwrap.close();
  }

  [Symbol.dispose](): void {
    this.close();
  }

  private convertKey(record: R): { readonly schema: Schema; readonly value: Struct; readonly id: unknown } | null {
    if (!(record.key instanceof Struct) || record.key.schema.field('id') === undefined) return null;
    const encoded = record.key.get('id');
    if (typeof encoded !== 'string') return null;
    let id: unknown;
    try {
      id = parseExtendedJson(encoded);
    } catch (error) {
      throw new ConnectDataError('MongoDB record key id is not valid Extended JSON', { cause: error });
    }
    const converted = convertDocument({ id }, undefined, this.options, true);
    return { schema: converted.schema, value: converted.value, id };
  }

  private isRewriteMode(): boolean {
    return this.options.deleteMode === 'rewrite' || this.options.deleteMode === 'rewrite-with-tombstone';
  }
}

function defaultOptions(): MongoTransformOptions {
  return Object.freeze({
    arrayEncoding: 'array',
    timestampMode: 'connect',
    flattenStruct: false,
    flattenDelimiter: '_',
    rewriteTombstoneDeletesWithId: false,
    deleteMode: 'tombstone',
    fieldNameAdjustmentMode: 'none',
  });
}

const { parse: parseJson } = JSON as unknown as {
  readonly parse: (text: string, reviver: (key: string, value: unknown, context: { readonly source?: string }) => unknown) => unknown;
};

/** Parses every Extended JSON form that MongoDB connectors write, including strict mode, without losing number types. */
export function parseExtendedJson(text: string): unknown {
  const canonical = parseJson(text, (_key, value, context) => {
    if (typeof value === 'number') {
      const source = context.source ?? String(value);
      if (Number.isSafeInteger(value) && /^-?\d+$/.test(source)) return value;
      return /^-?\d+$/.test(source) && BigInt.asIntN(64, BigInt(source)) === BigInt(source)
        ? { $numberLong: source }
        : { $numberDouble: source };
    }
    if (isDocument(value) && typeof value.$binary === 'string' && typeof value.$type === 'string') {
      return { $binary: { base64: value.$binary, subType: value.$type } };
    }
    if (isDocument(value) && typeof value.$date === 'number') return { $date: { $numberLong: String(value.$date) } };
    return value;
  });
  return EJSON.deserialize(canonical as Parameters<typeof EJSON.deserialize>[0], { relaxed: false });
}

function parseMongoDocument(value: unknown, field: string): Record<string, unknown> {
  if (typeof value !== 'string') throw new ConnectDataError('MongoDB ' + field + ' must be an Extended JSON string');
  let parsed: unknown;
  try {
    parsed = parseExtendedJson(value);
  } catch (error) {
    throw new ConnectDataError('MongoDB ' + field + ' contains invalid Extended JSON', { cause: error });
  }
  if (!isDocument(parsed)) throw new ConnectDataError('MongoDB ' + field + ' must encode a BSON document');
  return parsed;
}

function convertDocument(
  document: Readonly<Record<string, unknown>>,
  schemaName: string | undefined,
  options: MongoTransformOptions,
  required: boolean,
): ConvertedDocument {
  const schema = inferDocumentSchema([document], schemaName, options, !required);
  const value = convertValue(document, schema, options, 'document');
  if (!(value instanceof Struct)) throw new ConnectDataError('MongoDB document conversion did not produce a struct');
  return { schema, value };
}

export function convertMongoDocumentPair(
  before: Readonly<Record<string, unknown>> | null,
  after: Readonly<Record<string, unknown>> | null,
  schemaName: string | undefined,
): ConvertedMongoDocumentPair {
  const options = defaultOptions();
  const documents = [before, after].filter((document): document is Readonly<Record<string, unknown>> => document !== null);
  const schema = inferDocumentSchema(documents, schemaName, options, true);
  return Object.freeze({
    schema,
    before: before === null ? null : convertValue(before, schema, options, 'before') as Struct,
    after: after === null ? null : convertValue(after, schema, options, 'after') as Struct,
  });
}

export function convertMongoOutboxDocument(
  value: unknown,
  schemaName: string | undefined,
  fieldTimestamp: string | null,
  fieldPayload: string,
  expandPayload: boolean,
): ConvertedDocument {
  const document = parseMongoDocument(value, 'after');
  const converted = convertDocument(document, schemaName, defaultOptions(), true);
  const timestampSchema = Schema.primitive('int64', {
    name: TIMESTAMP_SCHEMA_NAME,
    version: 1,
  });
  const fields = converted.schema.fields.map((field): SchemaFieldDefinition => {
    if (fieldTimestamp !== null && field.name === fieldTimestamp) return { name: field.name, schema: timestampSchema };
    if (!expandPayload && field.name === fieldPayload && isDocument(document[fieldPayload])) {
      return { name: field.name, schema: Schema.primitive('string', { optional: true }) };
    }
    return { name: field.name, schema: field.schema };
  });
  const schema = Schema.struct(fields, copySchemaOptions(converted.schema));
  const result = new Struct(schema);
  for (const field of schema.fields) {
    const member = converted.value.get(field.name);
    if (fieldTimestamp !== null && field.name === fieldTimestamp) {
      result.put(field.name, member);
    } else if (!expandPayload && field.name === fieldPayload && isDocument(document[fieldPayload])) {
      result.put(field.name, EJSON.stringify(document[fieldPayload], null, 2, { relaxed: false }));
    } else {
      result.put(field.name, member);
    }
  }
  return { schema, value: result.validate() };
}

function inferDocumentSchema(
  documents: readonly Readonly<Record<string, unknown>>[],
  schemaName: string | undefined,
  options: MongoTransformOptions,
  optional: boolean,
): Schema {
  const names = new Set<string>();
  for (const document of documents) {
    for (const name of Object.keys(document)) names.add(name);
  }
  const fields: SchemaFieldDefinition[] = [];
  for (const rawName of names) {
    const fieldName = adjustFieldName(rawName, options.fieldNameAdjustmentMode);
    const values = documents
      .filter((document) => Object.hasOwn(document, rawName))
      .map((document) => document[rawName]);
    fields.push({
      name: fieldName,
      schema: inferValueSchema(values, nestedSchemaName(schemaName, fieldName), options),
    });
  }
  return Schema.struct(fields, {
    optional,
    ...(schemaName === undefined ? {} : { name: schemaName }),
  });
}

function inferValueSchema(
  values: readonly unknown[],
  schemaName: string | undefined,
  options: MongoTransformOptions,
): Schema {
  const present = values.filter((value) => value !== null && value !== undefined);
  if (present.length === 0) return optionalSchema('string');

  if (present.every(isDocument)) {
    return inferDocumentSchema(present, schemaName, options, true);
  }
  if (present.every((value) => Array.isArray(value))) {
    return inferArraySchema(present as readonly unknown[][], schemaName, options);
  }

  const first = inferSingleValueSchema(present[0], schemaName, options);
  for (let index = 1; index < present.length; index++) {
    const next = inferSingleValueSchema(present[index], schemaName, options);
    if (!first.equals(next)) {
      throw new ConnectDataError(
        'MongoDB array elements or merged document fields have incompatible BSON types at ' + (schemaName ?? 'document'),
      );
    }
  }
  return first;
}

function inferSingleValueSchema(
  value: unknown,
  schemaName: string | undefined,
  options: MongoTransformOptions,
): Schema {
  if (value === null || value === undefined) return optionalSchema('string');
  if (typeof value === 'string' || value instanceof ObjectId || value instanceof Decimal128 ||
    value instanceof BSONSymbol || value instanceof MaxKey || value instanceof MinKey) return optionalSchema('string');
  if (typeof value === 'boolean') return optionalSchema('boolean');
  if (value instanceof Int32) return optionalSchema('int32');
  if (value instanceof Timestamp) {
    if (options.timestampMode === 'connect') {
      return Schema.primitive('int64', { name: TIMESTAMP_SCHEMA_NAME, version: 1, optional: true });
    }
    return Schema.struct([
      { name: 'time', schema: Schema.INT64_SCHEMA },
      { name: 'increment', schema: Schema.INT64_SCHEMA },
    ], { name: BSON_TIMESTAMP_SCHEMA_NAME, version: 1, optional: true });
  }
  if (value instanceof Long || typeof value === 'bigint') return optionalSchema('int64');
  if (value instanceof Double) return optionalSchema('float64');
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) throw new ConnectDataError('MongoDB floating-point values must be finite');
    if (Number.isInteger(value) && value >= -2_147_483_648 && value <= 2_147_483_647) return optionalSchema('int32');
    if (Number.isSafeInteger(value)) return optionalSchema('int64');
    return optionalSchema('float64');
  }
  if (value instanceof Date) return Schema.primitive('int64', {
    name: TIMESTAMP_SCHEMA_NAME,
    version: 1,
    optional: true,
  });
  if (value instanceof Binary) return optionalSchema('bytes');
  if (value instanceof BSONRegExp) {
    return Schema.struct([
      { name: 'regex', schema: optionalSchema('string') },
      { name: 'options', schema: optionalSchema('string') },
    ], { name: REGEX_SCHEMA_NAME, version: 1, optional: true });
  }
  if (value instanceof Code && value.scope !== null) {
    const scopeSchema = inferDocumentSchema(
      [value.scope as Readonly<Record<string, unknown>>],
      nestedSchemaName(schemaName, 'scope'),
      options,
      true,
    );
    return Schema.struct([
      { name: 'code', schema: optionalSchema('string') },
      { name: 'scope', schema: scopeSchema },
    ], {
      optional: true,
      ...(schemaName === undefined ? {} : { name: schemaName }),
    });
  }
  if (value instanceof Code) return optionalSchema('string');
  if (Array.isArray(value)) return inferArraySchema([value], schemaName, options);
  if (isDocument(value)) return inferDocumentSchema([value], schemaName, options, true);
  throw new ConnectDataError('Unsupported MongoDB BSON value type at ' + (schemaName ?? 'document'));
}

function inferArraySchema(
  arrays: readonly (readonly unknown[])[],
  schemaName: string | undefined,
  options: MongoTransformOptions,
): Schema {
  if (options.arrayEncoding === 'document') {
    const maxLength = arrays.reduce((maximum, value) => Math.max(maximum, value.length), 0);
    const fields: SchemaFieldDefinition[] = [];
    for (let index = 0; index < maxLength; index++) {
      const members = arrays.flatMap((array) => index < array.length ? [array[index]] : []);
      fields.push({
        name: '_' + index,
        schema: inferValueSchema(members, nestedSchemaName(schemaName, '_' + index), options),
      });
    }
    return Schema.struct(fields, {
      optional: true,
      ...(schemaName === undefined ? {} : { name: schemaName }),
    });
  }

  const members = arrays.flatMap((array) => array);
  const elementSchema = members.length === 0
    ? optionalSchema('string')
    : inferValueSchema(members, schemaName, options);
  return Schema.array(elementSchema.withOptional(), { optional: true });
}

function convertValue(value: unknown, schema: Schema, options: MongoTransformOptions, path: string): unknown {
  if (value === null || value === undefined) return null;

  if (schema.type === 'struct') {
    if (value instanceof BSONRegExp) {
      return new Struct(schema).put('regex', value.pattern).put('options', value.options).validate();
    }
    if (value instanceof Timestamp && options.timestampMode === 'struct') {
      return new Struct(schema)
        .put('time', BigInt(value.t))
        .put('increment', BigInt(value.i))
        .validate();
    }
    if (value instanceof Code && value.scope !== null) {
      const scopeField = schema.field('scope');
      if (scopeField === undefined) throw new ConnectDataError('MongoDB JavaScript scope schema is missing scope');
      return new Struct(schema)
        .put('code', value.code)
        .put('scope', convertValue(value.scope, scopeField.schema, options, path + '.scope'))
        .validate();
    }
    if (options.arrayEncoding === 'document' && Array.isArray(value)) {
      const struct = new Struct(schema);
      for (let index = 0; index < value.length; index++) {
        const fieldName = '_' + index;
        const field = schema.field(fieldName);
        if (field !== undefined) struct.put(fieldName, convertValue(value[index], field.schema, options, path + '[' + index + ']'));
      }
      return struct.validate();
    }
    if (!isDocument(value)) throw new ConnectDataError('MongoDB value at ' + path + ' does not match a document schema');
    const struct = new Struct(schema);
    for (const [rawName, member] of Object.entries(value)) {
      if (member === undefined) continue;
      const fieldName = adjustFieldName(rawName, options.fieldNameAdjustmentMode);
      const field = schema.field(fieldName);
      if (field === undefined) throw new ConnectDataError('MongoDB field ' + rawName + ' is not present in its inferred schema');
      struct.put(fieldName, convertValue(member, field.schema, options, path + '.' + rawName));
    }
    return struct.validate();
  }

  if (schema.type === 'array') {
    if (!Array.isArray(value)) throw new ConnectDataError('MongoDB value at ' + path + ' does not match an array schema');
    return value.map((member, index) => convertValue(member, schema.valueSchema!, options, path + '[' + index + ']'));
  }

  switch (schema.type) {
    case 'string':
      if (value instanceof ObjectId) return value.toHexString();
      if (value instanceof Decimal128 || value instanceof BSONSymbol) return value.toString();
      if (value instanceof MaxKey) return 'MaxKey';
      if (value instanceof MinKey) return 'MinKey';
      if (value instanceof Code) return value.code;
      if (typeof value === 'string') return value;
      return String(value);
    case 'int8':
    case 'int16':
    case 'int32':
      return numberValue(value);
    case 'int64':
      if (schema.name === TIMESTAMP_SCHEMA_NAME && value instanceof Date) return BigInt(value.getTime());
      if (schema.name === TIMESTAMP_SCHEMA_NAME && value instanceof Timestamp) {
        return BigInt(value.t) * 1_000n;
      }
      return bigintValue(value);
    case 'float32':
    case 'float64':
      return Number(numberValue(value));
    case 'boolean':
      if (typeof value !== 'boolean') throw new ConnectDataError('MongoDB boolean value at ' + path + ' is invalid');
      return value;
    case 'bytes':
      if (!(value instanceof Binary)) throw new ConnectDataError('MongoDB binary value at ' + path + ' is invalid');
      return value.buffer.subarray(0, value.position);
    default:
      throw new ConnectDataError('Unsupported MongoDB schema type at ' + path);
  }
}

function applyRemovedFields(document: Record<string, unknown>, description: unknown): void {
  const updateDescription = asStruct(description);
  for (const path of readStringArray(updateDescription?.get('removedFields'))) {
    const segments = path.split('.');
    if (segments.some((segment) => segment.length === 0)) continue;
    let current: Record<string, unknown> = document;
    let reachable = true;
    for (const segment of segments.slice(0, -1)) {
      const parent = current[segment];
      if (!isDocument(parent)) {
        reachable = false;
        break;
      }
      current = parent;
    }
    if (reachable) current[segments[segments.length - 1]!] = null;
  }
}

function normalizedEnvelopeSchema(schema: Schema, documentSchema: Schema): Schema {
  const fields = schema.fields.map((field): SchemaFieldDefinition => {
    if (field.name === 'before' || field.name === 'after') {
      return { name: field.name, schema: documentSchema.withOptional() };
    }
    return { name: field.name, schema: field.schema };
  });
  return Schema.struct(fields, copySchemaOptions(schema));
}

function outputSchemaName<R extends ConnectRecord<R>>(record: R, mode: FieldNameAdjustmentMode): string | undefined {
  const name = record.valueSchema?.name;
  const base = name !== undefined && Envelope.isEnvelopeSchema(name)
    ? name.slice(0, -Envelope.SCHEMA_NAME_SUFFIX.length)
    : record.topic ?? undefined;
  return base === undefined ? undefined : adjustSchemaName(base, mode);
}

function flattenStruct(value: Struct, schema: Schema, delimiter: string): ConvertedDocument {
  const fields: SchemaFieldDefinition[] = [];
  const entries: { readonly name: string; readonly schema: Schema; readonly value: unknown }[] = [];
  const walk = (currentValue: Struct, currentSchema: Schema, prefix: string): void => {
    for (const field of currentSchema.fields) {
      const name = prefix.length === 0 ? field.name : prefix + delimiter + field.name;
      const child = currentValue.get(field.name);
      if (field.schema.type === 'struct') {
        if (child instanceof Struct) walk(child, field.schema, name);
        else walkEmpty(field.schema, name);
      } else {
        fields.push({ name, schema: field.schema });
        entries.push({ name, schema: field.schema, value: child });
      }
    }
  };
  const walkEmpty = (currentSchema: Schema, prefix: string): void => {
    for (const field of currentSchema.fields) {
      const name = prefix + delimiter + field.name;
      if (field.schema.type === 'struct') walkEmpty(field.schema, name);
      else {
        fields.push({ name, schema: field.schema });
        entries.push({ name, schema: field.schema, value: null });
      }
    }
  };
  walk(value, schema, '');
  const flattenedSchema = Schema.struct(fields, copySchemaOptions(schema));
  const flattenedValue = new Struct(flattenedSchema);
  for (const entry of entries) flattenedValue.put(entry.name, entry.value);
  return { schema: flattenedSchema, value: flattenedValue.validate() };
}

function copyStruct(value: Struct, schema: Schema): Struct {
  const copy = new Struct(schema);
  for (const field of schema.fields) {
    if (value.schema.field(field.name) !== undefined && value.has(field.name)) {
      copy.put(field.name, value.get(field.name));
    } else if (field.schema.hasDefaultValue) {
      copy.put(field.name, field.schema.defaultValue);
    }
  }
  return copy.validate();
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

function nestedSchemaName(parent: string | undefined, name: string): string | undefined {
  return parent === undefined ? name : parent + '.' + name;
}

function optionalSchema(type: 'string' | 'boolean' | 'int32' | 'int64' | 'float64' | 'bytes'): Schema {
  return Schema.primitive(type, { optional: true });
}

function numberValue(value: unknown): number {
  if (value instanceof Int32) return value.value;
  if (value instanceof Long) return Number(value.toString());
  if (value instanceof Double) return value.value;
  if (value instanceof Decimal128) return Number(value.toString());
  if (typeof value === 'bigint') return Number(value);
  if (typeof value === 'number') return value;
  throw new ConnectDataError('MongoDB numeric value is invalid');
}

function bigintValue(value: unknown): bigint {
  if (value instanceof Long) return BigInt(value.toString());
  if (value instanceof Int32) return BigInt(value.value);
  if (value instanceof Double) return BigInt(Math.trunc(value.value));
  if (typeof value === 'bigint') return value;
  if (typeof value === 'number' && Number.isSafeInteger(value)) return BigInt(value);
  throw new ConnectDataError('MongoDB 64-bit integer value is invalid');
}

function isDocument(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value) ||
    value instanceof Date || value instanceof Uint8Array || value instanceof ObjectId ||
    value instanceof Decimal128 || value instanceof BSONSymbol || value instanceof Binary ||
    value instanceof BSONRegExp || value instanceof Code || value instanceof Timestamp ||
    value instanceof Long || value instanceof Int32 || value instanceof Double ||
    value instanceof MaxKey || value instanceof MinKey) return false;
  const prototype = Object.getPrototypeOf(value) as object | null;
  return prototype === Object.prototype || prototype === null;
}

function asStruct(value: unknown): Struct | null {
  return value instanceof Struct ? value : null;
}

function readStringArray(value: unknown): readonly string[] {
  if (!Array.isArray(value)) return [];
  return value.filter((member): member is string => typeof member === 'string');
}

function adjustFieldName(name: string, mode: FieldNameAdjustmentMode): string {
  if (mode === 'none') return name;
  if (mode === 'avro_unicode') {
    return name.replace(/^[0-9]|[^A-Za-z0-9]/g, (unit) => `_u${unit.charCodeAt(0).toString(16).padStart(4, '0')}`);
  }
  const adjusted = name.replace(/[^A-Za-z0-9_]/g, '_');
  return /^[A-Za-z_]/.test(adjusted) ? adjusted : '_' + adjusted;
}

function adjustSchemaName(name: string, mode: FieldNameAdjustmentMode): string {
  if (mode === 'none') return name;
  return name.split('.').map((part) => adjustFieldName(part, mode)).join('.');
}

function readEnum<const T extends string>(
  value: unknown,
  defaultValue: T,
  allowed: readonly T[],
  name: string,
): T {
  const raw = value === undefined ? defaultValue : value;
  if (typeof raw !== 'string') throw new ConnectDataError(name + ' must be a string');
  const normalized = raw.trim().toLowerCase();
  if (!allowed.includes(normalized as T)) throw new ConnectDataError(name + ' must be one of ' + allowed.join(', '));
  return normalized as T;
}

function readBoolean(value: unknown, defaultValue: boolean, name: string): boolean {
  if (value === undefined) return defaultValue;
  if (typeof value === 'boolean') return value;
  if (typeof value === 'string') {
    if (value.trim().toLowerCase() === 'true') return true;
    if (value.trim().toLowerCase() === 'false') return false;
  }
  throw new ConnectDataError(name + ' must be true or false');
}

function readString(value: unknown, defaultValue: string, name: string): string {
  if (value === undefined) return defaultValue;
  if (typeof value !== 'string') throw new ConnectDataError(name + ' must be a string');
  return value;
}
