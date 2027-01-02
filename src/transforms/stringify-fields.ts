/// <reference lib="esnext.disposable" preserve="true" />
import { ConnectDataError, Schema, Struct, type SchemaFieldDefinition } from '../connect/data.js';
import { JsonConverter } from '../connect/converter.js';
import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';

interface PathNode {
  target: boolean;
  readonly children: Map<string, PathNode>;
}

const makePathNode = (): PathNode => ({ target: false, children: new Map() });

export class StringifyFields<R extends ConnectRecord<R>> implements Transformation<R> {
  private root = makePathNode();
  private schemaCache = new WeakMap<Schema, Schema>();
  private readonly jsonConverter = new JsonConverter({ schemasEnable: false, decimalFormat: 'NUMERIC' });

  constructor(config: Readonly<Record<string, unknown>> = {}) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    const configuredFields = config['fields'];
    const fields = typeof configuredFields === 'string'
      ? configuredFields.split(',').map((field) => field.trim())
      : Array.isArray(configuredFields) && configuredFields.every((field) => typeof field === 'string')
        ? configuredFields as string[]
        : null;
    if (fields === null || fields.length === 0 || fields.some((field) => field.trim().length === 0)) {
      throw new ConnectDataError('fields must be a non-empty comma-separated list of value field paths');
    }

    const root = makePathNode();
    for (const path of fields) {
      const segments = path.split('.').map((segment) => segment.trim());
      if (segments.some((segment) => segment.length === 0)) {
        throw new ConnectDataError(`Field path ${path} contains an empty path segment`);
      }
      let node = root;
      for (const segment of segments) {
        let child = node.children.get(segment);
        if (child === undefined) {
          child = makePathNode();
          node.children.set(segment, child);
        }
        node = child;
      }
      node.target = true;
    }
    this.root = root;
    this.schemaCache = new WeakMap<Schema, Schema>();
  }

  apply(record: R): R {
    if (!(record.value instanceof Struct) || record.valueSchema?.type !== 'struct') return record;
    let schema = this.schemaCache.get(record.valueSchema) ?? null;
    if (schema === null) {
      const changedNames = new Set<string>();
      schema = retypeSchema(record.valueSchema, this.root, changedNames, '');
      if (changedNames.size > 0) checkRetypedSchemaNames(schema, changedNames, new Map(), new Map(), '');
      this.schemaCache.set(record.valueSchema, schema);
    }
    if (schema === record.valueSchema) return record;

    const value = transformStruct(record.value, schema, this.root, this.jsonConverter, '');
    return record.newRecord(
      record.topic,
      record.kafkaPartition,
      record.keySchema,
      record.key,
      schema,
      value,
      record.timestamp,
      record.headers,
    );
  }

  close(): void {
    this.schemaCache = new WeakMap<Schema, Schema>();
    this.jsonConverter.close();
  }

  [Symbol.dispose](): void {
    this.close();
  }
}

function retypeSchema(schema: Schema, node: PathNode, changedNames: Set<string>, path: string): Schema {
  if (schema.type !== 'struct') return schema;
  let changed = false;
  const fields: SchemaFieldDefinition[] = schema.fields.map((field) => {
    const child = node.children.get(field.name);
    if (child === undefined) return { name: field.name, schema: field.schema };
    if (child.target) {
      if (field.schema.type === 'string') return { name: field.name, schema: field.schema };
      changed = true;
      return {
        name: field.name,
        schema: Schema.primitive('string', field.schema.optional ? { optional: true } : {}),
      };
    }
    if (field.schema.type !== 'struct') {
      throw new ConnectDataError(`Field path '${path.length === 0 ? field.name : `${path}.${field.name}`}' navigates into a non-struct field`);
    }
    const childPath = path.length === 0 ? field.name : `${path}.${field.name}`;
    const nestedSchema = retypeSchema(field.schema, child, changedNames, childPath);
    if (nestedSchema !== field.schema) changed = true;
    return { name: field.name, schema: nestedSchema };
  });
  if (!changed) return schema;
  if (schema.name !== undefined) changedNames.add(schema.name);
  return Schema.struct(fields, {
    optional: schema.optional,
    ...(schema.name === undefined ? {} : { name: schema.name }),
    ...(schema.version === undefined ? {} : { version: schema.version }),
    ...(schema.doc === undefined ? {} : { doc: schema.doc }),
    parameters: schema.parameters,
  });
}

function checkRetypedSchemaNames(
  schema: Schema,
  changedNames: ReadonlySet<string>,
  schemas: Map<string, Schema>,
  paths: Map<string, string>,
  pathPrefix: string,
): void {
  if (schema.type !== 'struct') return;
  for (const field of schema.fields) {
    const path = pathPrefix.length === 0 ? field.name : `${pathPrefix}.${field.name}`;
    const fieldSchema = field.schema;
    if (fieldSchema.type !== 'struct') continue;
    if (fieldSchema.name !== undefined && changedNames.has(fieldSchema.name)) {
      const first = schemas.get(fieldSchema.name);
      if (first !== undefined && !first.equals(fieldSchema)) {
        throw new ConnectDataError(
          `Fields ${paths.get(fieldSchema.name)} and ${path} share schema ${fieldSchema.name} but stringify different paths`,
        );
      }
      if (first === undefined) {
        schemas.set(fieldSchema.name, fieldSchema);
        paths.set(fieldSchema.name, path);
      }
    }
    checkRetypedSchemaNames(fieldSchema, changedNames, schemas, paths, path);
  }
}

function transformStruct(
  value: Struct,
  schema: Schema,
  node: PathNode,
  converter: JsonConverter,
  pathPrefix: string,
): Struct {
  const result = new Struct(schema);
  for (const field of value.schema.fields) {
    const child = node.children.get(field.name);
    const path = pathPrefix.length === 0 ? field.name : `${pathPrefix}.${field.name}`;
    const fieldValue = value.has(field.name)
      ? value.get(field.name)
      : field.schema.hasDefaultValue ? field.schema.defaultValue : null;
    if (child === undefined) {
      result.put(field.name, fieldValue);
    } else if (child.target) {
      if (fieldValue !== null && typeof fieldValue !== 'string') {
        try {
          const json = converter.fromConnectData('_stringify', field.schema, fieldValue);
          if (json === null) throw new ConnectDataError('JSON converter returned a null result');
          result.put(field.name, Buffer.from(json).toString('utf8'));
        } catch (error) {
          throw new ConnectDataError(
            `Could not serialize field ${path} (schema type=${field.schema.type}, schema name=${field.schema.name ?? 'null'}, value class=${valueClass(fieldValue)}) to a JSON string`,
            { cause: error },
          );
        }
      } else {
        result.put(field.name, fieldValue);
      }
    } else if (fieldValue === null) {
      result.put(field.name, null);
    } else {
      const updatedSchema = schema.field(field.name)!.schema;
      if (updatedSchema === field.schema) {
        result.put(field.name, fieldValue);
      } else {
        if (!(fieldValue instanceof Struct)) throw new ConnectDataError(`Field path ${path} requires a struct value`);
        result.put(field.name, transformStruct(fieldValue, updatedSchema, child, converter, path));
      }
    }
  }
  return result;
}

function valueClass(value: unknown): string {
  if (value === null) return 'null';
  if (value instanceof Uint8Array) return 'Uint8Array';
  if (value instanceof Struct) return 'Struct';
  if (Array.isArray(value)) return 'Array';
  return typeof value;
}
