/// <reference lib="esnext.disposable" preserve="true" />
import { ConnectDataError, Schema, Struct, type SchemaFieldDefinition, type SchemaOptions } from '../connect/data.js';
import { Envelope } from '../connect/envelope.js';
import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';
import { applyJavaRegexReplacement, compileJavaFullMatch } from './regex-router.js';

export interface ToLogicalTopicRouterConfig extends Readonly<Record<string, unknown>> {
  readonly 'topic.regex'?: string;
  readonly 'topic.replacement'?: string;
  readonly 'key.enforce.uniqueness'?: boolean | string;
  readonly 'key.field.name'?: string;
  readonly 'key.field.regex'?: string;
  readonly 'key.field.replacement'?: string;
  readonly 'schema.name.adjustment.mode'?: 'none' | 'avro' | 'avro_unicode' | string;
  readonly 'logical.destination.cache.size'?: number | string;
}

export class ToLogicalTopicRouter<R extends ConnectRecord<R>> implements Transformation<R> {
  private topicRegex: RegExp | null = null;
  private topicReplacement = '';
  private keyFieldRegex: RegExp | null = null;
  private keyFieldReplacement = '';
  private keyFieldName = '__dbz__sourceIdentifier';
  private keyEnforceUniqueness = true;
  private schemaNameAdjustmentMode: 'none' | 'avro' | 'avro_unicode' = 'none';
  private cacheSize = 16;
  private readonly topicCache = new Map<string, string | null>();
  private readonly keyValueCache = new Map<string, string>();
  private keySchemaCache = new WeakMap<Schema, Map<string, Schema>>();
  private envelopeSchemaCache = new WeakMap<Schema, Map<string, Schema>>();

  constructor(config: ToLogicalTopicRouterConfig = {}) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    const topicRegex = requiredString(config['topic.regex'], 'topic.regex');
    const topicReplacement = requiredString(config['topic.replacement'], 'topic.replacement');
    if (topicReplacement.length === 0) throw new ConnectDataError('topic.replacement must be non-empty');
    this.topicRegex = compileRegex(topicRegex, 'topic.regex');
    this.topicReplacement = topicReplacement;

    const keyFieldRegex = optionalString(config['key.field.regex'], 'key.field.regex')?.trim() ?? '';
    const keyFieldReplacement = optionalString(config['key.field.replacement'], 'key.field.replacement') ?? '';
    if (keyFieldRegex.length > 0 && keyFieldReplacement.trim().length === 0) {
      throw new ConnectDataError('key.field.replacement must be non-empty when key.field.regex is set');
    }
    this.keyFieldRegex = keyFieldRegex.length === 0 ? null : compileRegex(keyFieldRegex, 'key.field.regex');
    this.keyFieldReplacement = keyFieldReplacement;

    const keyFieldName = config['key.field.name'] ?? '__dbz__sourceIdentifier';
    if (typeof keyFieldName !== 'string' || keyFieldName.length === 0) {
      throw new ConnectDataError('key.field.name must be a non-empty string');
    }
    this.keyFieldName = keyFieldName;
    this.keyEnforceUniqueness = readBoolean(config['key.enforce.uniqueness'], true, 'key.enforce.uniqueness');

    const mode = config['schema.name.adjustment.mode'] ?? 'none';
    if (typeof mode !== 'string' || !['none', 'avro', 'avro_unicode'].includes(mode.toLowerCase())) {
      throw new ConnectDataError('schema.name.adjustment.mode must be none, avro, or avro_unicode');
    }
    this.schemaNameAdjustmentMode = mode.toLowerCase() as 'none' | 'avro' | 'avro_unicode';

    const cacheSizeValue = config['logical.destination.cache.size'] ?? 16;
    const cacheSize = typeof cacheSizeValue === 'string' ? Number(cacheSizeValue) : cacheSizeValue;
    if (typeof cacheSize !== 'number' || !Number.isSafeInteger(cacheSize) || cacheSize < 1) {
      throw new ConnectDataError('logical.destination.cache.size must be a positive integer');
    }
    this.cacheSize = cacheSize;
    this.topicCache.clear();
    this.keyValueCache.clear();
    this.keySchemaCache = new WeakMap<Schema, Map<string, Schema>>();
    this.envelopeSchemaCache = new WeakMap<Schema, Map<string, Schema>>();
  }

  apply(record: R): R {
    if (record.topic === null) throw new ConnectDataError('ToLogicalTopicRouter requires a record topic');
    const oldTopic = record.topic;
    const newTopic = this.determineNewTopic(oldTopic);
    if (newTopic === null || newTopic.length === 0) return record;

    let keySchema: Schema | null = null;
    let key: unknown = null;
    if (record.key !== null) {
      if (!(record.key instanceof Struct)) {
        throw new ConnectDataError('ToLogicalTopicRouter requires a struct record key when the key is present');
      }
      keySchema = this.updateKeySchema(record.key.schema, newTopic);
      key = this.updateKey(record.key, keySchema, oldTopic);
    }

    if (record.value === null || !Envelope.isEnvelopeSchema(record.valueSchema)) {
      return record.newRecord(
        newTopic,
        record.kafkaPartition,
        keySchema,
        key,
        record.valueSchema,
        record.value,
        record.timestamp,
        record.headers,
      );
    }
    if (!(record.value instanceof Struct) || record.valueSchema === null) {
      throw new ConnectDataError('ToLogicalTopicRouter requires a struct value for Debezium envelopes');
    }

    const valueSchema = this.updateEnvelopeSchema(record.valueSchema, newTopic);
    const value = this.updateEnvelope(record.value, valueSchema);
    return record.newRecord(
      newTopic,
      record.kafkaPartition,
      keySchema,
      key,
      valueSchema,
      value,
      record.timestamp,
      record.headers,
    );
  }

  close(): void {
    this.topicCache.clear();
    this.keyValueCache.clear();
  }

  [Symbol.dispose](): void {
    this.close();
  }

  private determineNewTopic(oldTopic: string): string | null {
    const cached = this.getCacheValue(this.topicCache, oldTopic);
    if (cached.found) return cached.value;
    const regex = this.topicRegex;
    if (regex === null) throw new ConnectDataError('ToLogicalTopicRouter has not been configured');
    const match = regex.exec(oldTopic);
    const newTopic = match !== null
      ? applyJavaRegexReplacement(match, this.topicReplacement, 'ToLogicalTopicRouter')
      : null;
    this.setCacheValue(this.topicCache, oldTopic, newTopic);
    return newTopic;
  }

  private physicalTableIdentifier(oldTopic: string): string {
    const cached = this.getCacheValue(this.keyValueCache, oldTopic);
    if (cached.found) return cached.value;
    const regex = this.keyFieldRegex;
    const match = regex?.exec(oldTopic) ?? null;
    const identifier = match !== null
      ? applyJavaRegexReplacement(match, this.keyFieldReplacement, 'ToLogicalTopicRouter')
      : oldTopic;
    this.setCacheValue(this.keyValueCache, oldTopic, identifier);
    return identifier;
  }

  private updateKeySchema(oldSchema: Schema, newTopic: string): Schema {
    let byTopic = this.keySchemaCache.get(oldSchema);
    if (byTopic === undefined) {
      byTopic = new Map();
      this.keySchemaCache.set(oldSchema, byTopic);
    }
    const cached = byTopic.get(newTopic);
    if (cached !== undefined) return cached;

    const fields: SchemaFieldDefinition[] = oldSchema.fields.map((field) => ({ name: field.name, schema: field.schema }));
    if (this.keyEnforceUniqueness) fields.push({ name: this.keyFieldName, schema: Schema.STRING_SCHEMA });
    const schema = Schema.struct(fields, copyOptions(oldSchema, this.adjustSchemaName(`${newTopic}.Key`)));
    byTopic.set(newTopic, schema);
    return schema;
  }

  private updateKey(oldKey: Struct, newSchema: Schema, oldTopic: string): Struct {
    const key = copyStruct(oldKey, newSchema);
    if (this.keyEnforceUniqueness) key.put(this.keyFieldName, this.physicalTableIdentifier(oldTopic));
    return key;
  }

  private updateEnvelopeSchema(oldSchema: Schema, newTopic: string): Schema {
    let byTopic = this.envelopeSchemaCache.get(oldSchema);
    if (byTopic === undefined) {
      byTopic = new Map();
      this.envelopeSchemaCache.set(oldSchema, byTopic);
    }
    const cached = byTopic.get(newTopic);
    if (cached !== undefined) return cached;

    const dataField = oldSchema.field('before') ?? oldSchema.field('after');
    let newDataSchema: Schema | null = null;
    if (dataField !== undefined) {
      newDataSchema = Schema.struct(
        dataField.schema.fields.map((field) => ({ name: field.name, schema: field.schema })),
        copyOptions(dataField.schema, this.adjustSchemaName(`${newTopic}.Value`)),
      );
    }
    const fields = oldSchema.fields.map((field): SchemaFieldDefinition => ({
      name: field.name,
      schema: newDataSchema !== null && (field.name === 'before' || field.name === 'after')
        ? newDataSchema
        : field.schema,
    }));
    const schema = Schema.struct(fields, copyOptions(oldSchema, this.adjustSchemaName(Envelope.schemaName(newTopic))));
    byTopic.set(newTopic, schema);
    return schema;
  }

  private updateEnvelope(oldEnvelope: Struct, newSchema: Schema): Struct {
    const newEnvelope = new Struct(newSchema);
    const dataField = newSchema.field('before') ?? newSchema.field('after');
    const newDataSchema = dataField?.schema.type === 'struct' ? dataField.schema : null;
    for (const field of oldEnvelope.schema.fields) {
      if (!oldEnvelope.has(field.name)) continue;
      let value = oldEnvelope.get(field.name);
      if (newDataSchema !== null && (field.name === 'before' || field.name === 'after') && value !== null) {
        if (!(value instanceof Struct)) throw new ConnectDataError(`Debezium envelope ${field.name} value must be a struct`);
        value = copyStruct(value, newDataSchema);
      }
      newEnvelope.put(field.name, value);
    }
    return newEnvelope;
  }

  private adjustSchemaName(name: string): string {
    if (this.schemaNameAdjustmentMode === 'none') return name;
    let result = '';
    let first = true;
    for (const character of name.split('')) {
      if (character === '_' && this.schemaNameAdjustmentMode === 'avro_unicode') {
        result += '_u005f';
      } else if (first ? /^[A-Za-z_]$/.test(character) : /^[A-Za-z0-9_.]$/.test(character)) {
        result += character;
      } else if (first && this.schemaNameAdjustmentMode === 'avro' && /^[0-9]$/.test(character)) {
        result += `_${character}`;
      } else if (this.schemaNameAdjustmentMode === 'avro_unicode') {
        result += `_u${character.charCodeAt(0).toString(16).padStart(4, '0')}`;
      } else {
        result += '_';
      }
      first = false;
    }
    return result;
  }

  private getCacheValue<K, V>(cache: Map<K, V>, key: K):
    | { readonly found: true; readonly value: V }
    | { readonly found: false; readonly value: null } {
    if (!cache.has(key)) return { found: false, value: null };
    const value = cache.get(key)!;
    cache.delete(key);
    cache.set(key, value);
    return { found: true, value };
  }

  private setCacheValue<K, V>(cache: Map<K, V>, key: K, value: V): void {
    cache.delete(key);
    cache.set(key, value);
    while (cache.size > this.cacheSize) cache.delete(cache.keys().next().value!);
  }
}

export class ByLogicalTableRouter<R extends ConnectRecord<R>> extends ToLogicalTopicRouter<R> {
  constructor(config: Readonly<Record<string, unknown>> = {}) {
    super(legacyRouterConfig(config));
  }

  override configure(config: Readonly<Record<string, unknown>>): void {
    super.configure(legacyRouterConfig(config));
  }
}

function legacyRouterConfig(config: Readonly<Record<string, unknown>>): Readonly<Record<string, unknown>> {
  const adjusted = { ...config };
  adjusted['key.field.name'] ??= '__dbz__physicalTableIdentifier';
  if (adjusted['logical.destination.cache.size'] === undefined && adjusted['logical.table.cache.size'] !== undefined) {
    adjusted['logical.destination.cache.size'] = adjusted['logical.table.cache.size'];
  }
  return adjusted;
}

function copyOptions(schema: Schema, name: string): SchemaOptions {
  return {
    name,
    optional: schema.optional,
    ...(schema.version === undefined ? {} : { version: schema.version }),
    ...(schema.doc === undefined ? {} : { doc: schema.doc }),
    parameters: schema.parameters,
  };
}

function copyStruct(source: Struct, schema: Schema): Struct {
  const target = new Struct(schema);
  for (const field of source.schema.fields) {
    if (source.has(field.name) && schema.field(field.name) !== undefined) {
      target.put(field.name, source.get(field.name));
    }
  }
  return target;
}

function requiredString(value: unknown, name: string): string {
  if (typeof value !== 'string' || value.length === 0) throw new ConnectDataError(`${name} is required`);
  return value;
}

function optionalString(value: unknown, name: string): string | undefined {
  if (value === undefined || value === null) return undefined;
  if (typeof value !== 'string') throw new ConnectDataError(`${name} must be a string`);
  return value;
}

function readBoolean(value: unknown, fallback: boolean, name: string): boolean {
  if (value === undefined || value === null) return fallback;
  if (typeof value === 'boolean') return value;
  if (typeof value === 'string' && /^(true|false)$/i.test(value)) return value.toLowerCase() === 'true';
  throw new ConnectDataError(`${name} must be true or false`);
}

function compileRegex(value: string, name: string): RegExp {
  try {
    return compileJavaFullMatch(value);
  } catch (error) {
    throw new ConnectDataError(`${name} is invalid: ${value}`, { cause: error });
  }
}
