/// <reference lib="esnext.disposable" preserve="true" />
import { ConnectDataError, Schema, Struct } from '../connect/data.js';
import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';
import {
  createNullPrototypeMap,
  isSchemalessMap,
  parseFieldPath,
  readFieldList,
  readFieldSyntaxVersion,
  readReplaceNullWithDefault,
  schemaFieldAtPath,
  schemaFieldDefinitionsAtPaths,
  schemalessMapValue,
  valueAtPath,
} from './field-path.js';

export class ValueToKey<R extends ConnectRecord<R>> implements Transformation<R> {
  private fields: readonly string[] = [];
  private fieldPaths: readonly ReturnType<typeof parseFieldPath>[] = [];
  private replaceNullWithDefault = true;
  private keySchemaCache = new WeakMap<Schema, Schema>();

  constructor(config: Readonly<Record<string, unknown>> = {}) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    this.fields = readFieldList(config['fields'], 'fields');
    const version = readFieldSyntaxVersion(config);
    this.fieldPaths = Object.freeze(this.fields.map((field) => parseFieldPath(field, 'fields', version)));
    this.replaceNullWithDefault = readReplaceNullWithDefault(config);
    this.keySchemaCache = new WeakMap<Schema, Schema>();
  }

  apply(record: R): R {
    const valueSchema = record.valueSchema;
    const value = record.value;
    let keySchema: Schema | null = null;
    let key: unknown;

    if (valueSchema === null) {
      if (!isSchemalessMap(value)) throw new ConnectDataError('ValueToKey requires a map value');
      key = createNullPrototypeMap(this.fieldPaths.map((path) => [
        path.source,
        schemalessMapValue(value, path),
      ] as const));
    } else {
      if (!(value instanceof Struct)) throw new ConnectDataError('ValueToKey requires a struct value when a schema is present');
      keySchema = this.keySchemaCache.get(valueSchema) ?? null;
      if (keySchema === null) {
        keySchema = Schema.struct(schemaFieldDefinitionsAtPaths(valueSchema, this.fieldPaths));
        this.keySchemaCache.set(valueSchema, keySchema);
      }
      const keyStruct = new Struct(keySchema);
      this.fieldPaths.forEach((path, index) => {
        const field = schemaFieldAtPath(valueSchema, path);
        if (field === null) throw new ConnectDataError(`Field does not exist: ${path.source}`);
        const keyFieldName = this.fields[index]!;
        keyStruct.put(keyFieldName, valueAtPath(value, path, this.replaceNullWithDefault));
      });
      key = keyStruct;
    }

    return record.newRecord(
      record.topic,
      record.kafkaPartition,
      keySchema,
      key,
      record.valueSchema,
      record.value,
      record.timestamp,
      record.headers,
    );
  }

  close(): void {
    this.keySchemaCache = new WeakMap<Schema, Schema>();
  }

  [Symbol.dispose](): void {
    this.close();
  }
}
