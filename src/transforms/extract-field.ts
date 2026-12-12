import { ConnectDataError } from '../connect/data.js';
import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';
import {
  parseFieldPath,
  readFieldSyntaxVersion,
  readReplaceNullWithDefault,
  schemaFieldAtPath,
  valueAtPath,
  isSchemalessMap,
  schemalessMapValue,
} from './field-path.js';

export type ExtractFieldTarget = 'key' | 'value';

export class ExtractField<R extends ConnectRecord<R>> implements Transformation<R> {
  private fieldPath = parseFieldPath('', 'field', 'V1');
  private replaceNullWithDefault = true;

  constructor(private readonly target: ExtractFieldTarget, config: Readonly<Record<string, unknown>> = {}) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    this.fieldPath = parseFieldPath(config['field'], 'field', readFieldSyntaxVersion(config));
    this.replaceNullWithDefault = readReplaceNullWithDefault(config);
  }

  apply(record: R): R {
    const isKey = this.target === 'key';
    const sourceSchema = isKey ? record.keySchema : record.valueSchema;
    const sourceValue = isKey ? record.key : record.value;
    let targetSchema = sourceSchema;
    let targetValue: unknown;

    if (sourceSchema === null) {
      if (sourceValue === null) {
        targetValue = null;
      } else {
        if (!isSchemalessMap(sourceValue)) throw new ConnectDataError(`ExtractField ${this.target} requires a map`);
        targetValue = schemalessMapValue(sourceValue, this.fieldPath);
      }
    } else {
      const field = schemaFieldAtPath(sourceSchema, this.fieldPath);
      if (field === null) throw new ConnectDataError(`Unknown field: ${this.fieldPath.source}`);
      targetSchema = field.schema;
      targetValue = sourceValue === null
        ? null
        : valueAtPath(sourceValue, this.fieldPath, this.replaceNullWithDefault);
    }

    if (isKey) {
      return record.newRecord(
        record.topic,
        record.kafkaPartition,
        targetSchema,
        targetValue,
        record.valueSchema,
        record.value,
        record.timestamp,
        record.headers,
      );
    }
    return record.newRecord(
      record.topic,
      record.kafkaPartition,
      record.keySchema,
      record.key,
      targetSchema,
      targetValue,
      record.timestamp,
      record.headers,
    );
  }

  close(): void {}
}

export class ExtractFieldKey<R extends ConnectRecord<R>> extends ExtractField<R> {
  constructor(config: Readonly<Record<string, unknown>> = {}) {
    super('key', config);
  }
}

export class ExtractFieldValue<R extends ConnectRecord<R>> extends ExtractField<R> {
  constructor(config: Readonly<Record<string, unknown>> = {}) {
    super('value', config);
  }
}
