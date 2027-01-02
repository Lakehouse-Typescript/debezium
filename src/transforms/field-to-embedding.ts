/// <reference lib="esnext.disposable" preserve="true" />
import { ConnectDataError, Schema, Struct, type SchemaFieldDefinition, type SchemaOptions } from '../connect/data.js';
import { Envelope } from '../connect/envelope.js';
import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';

export const FLOAT_VECTOR_LOGICAL_NAME = 'io.debezium.data.FloatVector';
export const FLOAT_VECTOR_SCHEMA_VERSION = 1;

export interface EmbeddingModel {
  embed(text: string): Promise<readonly number[]>;
  close?(): void | Promise<void>;
}

export type EmbeddingModelFactory = (config: Readonly<Record<string, unknown>>) => EmbeddingModel;

const FLOAT_VECTOR_SCHEMA = Schema.array(Schema.FLOAT32_SCHEMA, {
  name: FLOAT_VECTOR_LOGICAL_NAME,
  version: FLOAT_VECTOR_SCHEMA_VERSION,
});

/** Adds model-generated FloatVector values from selected Debezium envelope fields. */
export class FieldToEmbedding<R extends ConnectRecord<R>> implements Transformation<R> {
  private sourcePath: readonly string[] = [];
  private embeddingPath: readonly string[] | null = null;
  private model: EmbeddingModel | null = null;
  private readonly schemaCache = new WeakMap<Schema, Schema>();

  constructor(
    config: Readonly<Record<string, unknown>> = {},
    private readonly createModel: EmbeddingModelFactory = createOpenAiEmbeddingModel,
  ) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    this.sourcePath = readFieldPath(
      config['field.source'] ?? config['embeddings.field.source'],
      'field.source',
      true,
    )!;
    this.embeddingPath = readFieldPath(
      config['field.embedding'] ?? config['embeddings.field.embedding'],
      'field.embedding',
      false,
    );
    this.model = this.createModel(config);
  }

  apply(record: R): R | null {
    if (record.value === null || !Envelope.isEnvelopeSchema(record.valueSchema)) return record;
    throw new ConnectDataError('FieldToEmbedding requires TransformationChain.applyAsync for model inference');
  }

  async applyAsync(record: R): Promise<R | null> {
    const schema = record.valueSchema;
    if (record.value === null || !Envelope.isEnvelopeSchema(schema) || schema?.type !== 'struct') return record;
    if (!(record.value instanceof Struct)) throw new ConnectDataError('FieldToEmbedding requires a struct Debezium envelope');

    const text = sourceText(record.value, schema, this.sourcePath);
    if (text === null) return record;
    const model = this.model;
    if (model === null) throw new ConnectDataError('FieldToEmbedding has not been configured');
    const vector = normalizeVector(await model.embed(text));

    const embeddingPath = this.embeddingPath;
    if (embeddingPath === null) {
      return record.newRecord(
        record.topic,
        record.kafkaPartition,
        record.keySchema,
        record.key,
        FLOAT_VECTOR_SCHEMA,
        vector,
        record.timestamp,
        record.headers,
      );
    }

    let updatedSchema = this.schemaCache.get(schema);
    if (updatedSchema === undefined) {
      updatedSchema = addVectorField(schema, embeddingPath);
      this.schemaCache.set(schema, updatedSchema);
    }
    const updatedValue = addVectorValue(record.value, schema, updatedSchema, embeddingPath, vector);
    return record.newRecord(
      record.topic,
      record.kafkaPartition,
      record.keySchema,
      record.key,
      updatedSchema,
      updatedValue,
      record.timestamp,
      record.headers,
    );
  }

  async close(): Promise<void> {
    const model = this.model;
    this.model = null;
    await model?.close?.();
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }
}

/** Creates an OpenAI embeddings client using Node's built-in fetch implementation. */
export function createOpenAiEmbeddingModel(config: Readonly<Record<string, unknown>>): EmbeddingModel {
  const apiKey = requiredString(config['openai.api.key'], 'openai.api.key');
  const modelName = requiredString(config['openai.model.name'], 'openai.model.name');
  const configuredBaseUrl = optionalString(config['openai.baseUrl'] ?? config['openai.base.url'], 'openai.baseUrl');
  const baseUrl = configuredBaseUrl ?? 'https://api.openai.com/v1';
  const endpoint = baseUrl.replace(/\/+$/, '').endsWith('/embeddings')
    ? baseUrl.replace(/\/+$/, '')
    : `${baseUrl.replace(/\/+$/, '')}/embeddings`;
  const organizationId = optionalString(config['openai.organization.id'], 'openai.organization.id');
  const timeoutMs = readNonNegativeInteger(config['openai.operation.timeout.ms'], 15_000, 'openai.operation.timeout.ms');
  let endpointUrl: URL;
  try {
    endpointUrl = new URL(endpoint);
  } catch (error) {
    throw new ConnectDataError('openai.baseUrl must be a valid HTTP or HTTPS URL', { cause: error });
  }
  if (endpointUrl.protocol !== 'http:' && endpointUrl.protocol !== 'https:') {
    throw new ConnectDataError('openai.baseUrl must use HTTP or HTTPS');
  }

  return Object.freeze({
    async embed(text: string): Promise<readonly number[]> {
      const response = await fetch(endpointUrl, {
        method: 'POST',
        headers: {
          authorization: `Bearer ${apiKey}`,
          'content-type': 'application/json',
          ...(organizationId === undefined ? {} : { 'OpenAI-Organization': organizationId }),
        },
        body: JSON.stringify({ input: text, model: modelName }),
        signal: AbortSignal.timeout(timeoutMs),
      });
      if (!response.ok) {
        const details = await response.text().catch(() => '');
        throw new ConnectDataError(`OpenAI embeddings endpoint returned HTTP ${response.status}${details ? `: ${details}` : ''}`);
      }
      const payload: unknown = await response.json();
      if (!isRecord(payload) || !Array.isArray(payload.data) || !isRecord(payload.data[0]) ||
        !Array.isArray(payload.data[0].embedding)) {
        throw new ConnectDataError('OpenAI embeddings response did not contain data[0].embedding');
      }
      return normalizeVector(payload.data[0].embedding);
    },
  });
}

function sourceText(envelope: Struct, schema: Schema, path: readonly string[]): string | null {
  let currentValue: Struct = envelope;
  let currentSchema = schema;
  for (let index = 0; index < path.length; index++) {
    const name = path[index]!;
    if (currentSchema.type !== 'struct') {
      throw new ConnectDataError(`FieldToEmbedding source path ${path.join('.')} traverses non-struct field ${name}`);
    }
    const field = currentSchema.field(name);
    if (field === undefined) throw new ConnectDataError(`FieldToEmbedding source field ${path.join('.')} does not exist`);
    if (index === path.length - 1) {
      if (field.schema.type !== 'string') {
        throw new ConnectDataError(`FieldToEmbedding source field ${path.join('.')} must have a string schema`);
      }
      const value = currentValue.has(name)
        ? currentValue.get(name)
        : field.schema.hasDefaultValue ? field.schema.defaultValue : null;
      if (value === null) return null;
      if (typeof value !== 'string') throw new ConnectDataError(`FieldToEmbedding source field ${path.join('.')} must contain a string`);
      return value;
    }

    if (field.schema.type !== 'struct') {
      throw new ConnectDataError(`FieldToEmbedding source path ${path.join('.')} traverses non-struct field ${name}`);
    }
    const nestedValue = currentValue.has(name) ? currentValue.get(name) : field.schema.defaultValue;
    if (nestedValue === null || nestedValue === undefined) return null;
    if (!(nestedValue instanceof Struct)) {
      throw new ConnectDataError(`FieldToEmbedding source field ${name} must contain a struct`);
    }
    currentValue = nestedValue;
    currentSchema = field.schema;
  }
  return null;
}

function addVectorField(schema: Schema, path: readonly string[]): Schema {
  if (schema.type !== 'struct') throw new ConnectDataError('FieldToEmbedding can add fields only to struct schemas');
  const [name, ...rest] = path;
  if (name === undefined) throw new ConnectDataError('FieldToEmbedding destination path must not be empty');
  const existing = schema.field(name);
  let definitions: SchemaFieldDefinition[];
  if (rest.length === 0) {
    definitions = schema.fields
      .filter((field) => field.name !== name)
      .map((field) => ({ name: field.name, schema: field.schema }));
    definitions.push({ name, schema: FLOAT_VECTOR_SCHEMA });
  } else if (existing === undefined) {
    definitions = schema.fields.map((field) => ({ name: field.name, schema: field.schema }));
    definitions.push({ name, schema: createParentSchema(rest) });
  } else {
    if (existing.schema.type !== 'struct') {
      throw new ConnectDataError(`FieldToEmbedding destination parent ${name} must have a struct schema`);
    }
    const nestedSchema = addVectorField(existing.schema, rest);
    definitions = schema.fields.map((field) => ({ name: field.name, schema: field.name === name ? nestedSchema : field.schema }));
  }
  return Schema.struct(definitions, copySchemaOptions(schema));
}

function createParentSchema(path: readonly string[]): Schema {
  const [name, ...rest] = path;
  if (name === undefined) throw new ConnectDataError('FieldToEmbedding destination path must not be empty');
  return Schema.struct([{
    name,
    schema: rest.length === 0 ? FLOAT_VECTOR_SCHEMA : createParentSchema(rest),
  }], { optional: true });
}

function addVectorValue(
  value: Struct,
  originalSchema: Schema,
  updatedSchema: Schema,
  path: readonly string[],
  vector: readonly number[],
): Struct {
  const [name, ...rest] = path;
  if (name === undefined) throw new ConnectDataError('FieldToEmbedding destination path must not be empty');
  const output = new Struct(updatedSchema);
  for (const field of originalSchema.fields) {
    if (field.name === name && rest.length === 0) continue;
    if (!value.has(field.name)) continue;
    const fieldValue = value.get(field.name);
    if (field.name === name && rest.length > 0) {
      if (fieldValue === null) {
        output.put(field.name, null);
      } else if (fieldValue instanceof Struct && field.schema.type === 'struct') {
        const targetSchema = updatedSchema.field(name)!.schema;
        output.put(field.name, addVectorValue(fieldValue, field.schema, targetSchema, rest, vector));
      } else {
        throw new ConnectDataError(`FieldToEmbedding destination parent ${name} must contain a struct`);
      }
    } else if (fieldValue !== null) {
      output.put(field.name, fieldValue);
    } else {
      output.put(field.name, null);
    }
  }

  if (rest.length === 0) {
    output.put(name, vector);
  } else if (originalSchema.field(name) === undefined) {
    const targetSchema = updatedSchema.field(name)!.schema;
    output.put(name, createParentValue(targetSchema, rest, vector));
  }
  return output;
}

function createParentValue(schema: Schema, path: readonly string[], vector: readonly number[]): Struct {
  if (schema.type !== 'struct') throw new ConnectDataError('FieldToEmbedding destination parent must have a struct schema');
  const [name, ...rest] = path;
  if (name === undefined) throw new ConnectDataError('FieldToEmbedding destination path must not be empty');
  const output = new Struct(schema);
  if (rest.length === 0) output.put(name, vector);
  else output.put(name, createParentValue(schema.field(name)!.schema, rest, vector));
  return output;
}

function readFieldPath(value: unknown, name: string, required: boolean): readonly string[] | null {
  if ((value === undefined || value === null || value === '') && !required) return null;
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new ConnectDataError(`${name} must be a non-empty string`);
  }
  const path = value.split('.');
  if (path.some((segment) => segment.length === 0)) throw new ConnectDataError(`${name} contains an empty path segment`);
  return Object.freeze(path);
}

function normalizeVector(value: unknown): readonly number[] {
  if (!Array.isArray(value)) throw new ConnectDataError('Embedding model must return an array of numbers');
  return Object.freeze(value.map((member, index) => {
    if (typeof member !== 'number' || !Number.isFinite(member)) {
      throw new ConnectDataError(`Embedding vector element ${index} must be a finite number`);
    }
    const float32 = Math.fround(member);
    if (!Number.isFinite(float32)) throw new ConnectDataError(`Embedding vector element ${index} exceeds float32 range`);
    return float32;
  }));
}

function copySchemaOptions(schema: Schema): SchemaOptions {
  return {
    ...(schema.name === undefined ? {} : { name: schema.name }),
    ...(schema.version === undefined ? {} : { version: schema.version }),
    ...(schema.doc === undefined ? {} : { doc: schema.doc }),
    ...(schema.optional ? { optional: true } : {}),
    parameters: schema.parameters,
  };
}

function requiredString(value: unknown, name: string): string {
  if (typeof value !== 'string' || value.trim().length === 0) throw new ConnectDataError(`${name} must be a non-empty string`);
  return value;
}

function optionalString(value: unknown, name: string): string | undefined {
  if (value === undefined || value === null || value === '') return undefined;
  if (typeof value !== 'string') throw new ConnectDataError(`${name} must be a string`);
  return value;
}

function readNonNegativeInteger(value: unknown, fallback: number, name: string): number {
  const parsed = value === undefined || value === null || value === '' ? fallback : Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < 0) throw new ConnectDataError(`${name} must be a non-negative safe integer`);
  return parsed;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
