import { ConnectDataError, Schema, Struct, type SchemaFieldDefinition, type SchemaOptions } from './data.js';
import type { SourceRecord } from './record.js';

export type SchemaNameAdjustmentMode = 'none' | 'avro' | 'avro_unicode';

const AVRO_CONVERTERS = new Set([
  'io.confluent.connect.avro.AvroConverter',
  'io.apicurio.registry.utils.converter.AvroConverter',
]);

/** Applies Debezium's schema and field name adjustment modes to Connect records. */
export class SchemaNameAdjuster {
  private readonly schemaMode: SchemaNameAdjustmentMode;
  private readonly fieldMode: SchemaNameAdjustmentMode;
  private readonly schemas = new WeakMap<Schema, Schema>();
  private readonly schemaNameOrigins = new Map<string, string>();

  constructor(config: Readonly<Record<string, unknown>> = {}) {
    this.schemaMode = adjustmentMode(config['schema.name.adjustment.mode'], 'schema.name.adjustment.mode');
    const configuredFieldMode = adjustmentMode(config['field.name.adjustment.mode'], 'field.name.adjustment.mode');
    this.fieldMode = configuredFieldMode === 'none' && isUsingAvroConverter(config) ? 'avro' : configuredFieldMode;
  }

  adjust(record: SourceRecord): SourceRecord {
    if (this.schemaMode === 'none' && this.fieldMode === 'none') return record;

    const keySchema = record.keySchema === null ? null : this.adjustSchema(record.keySchema);
    const valueSchema = record.valueSchema === null ? null : this.adjustSchema(record.valueSchema);
    const key = record.keySchema === null || keySchema === null
      ? record.key
      : this.adjustValue(record.keySchema, keySchema, record.key);
    const value = record.valueSchema === null || valueSchema === null
      ? record.value
      : this.adjustValue(record.valueSchema, valueSchema, record.value);
    const headers = record.headers.map((header) => {
      const originalSchema = header.schema ?? null;
      const originalValue = header.value ?? null;
      const schema = originalSchema === null ? null : this.adjustSchema(originalSchema);
      const value = originalSchema === null || schema === null
        ? originalValue
        : this.adjustValue(originalSchema, schema, originalValue);
      return Object.freeze({ key: header.key, schema, value });
    });

    if (keySchema === record.keySchema && valueSchema === record.valueSchema && key === record.key &&
      value === record.value && headers.every((header, index) => header.schema === record.headers[index]?.schema &&
        header.value === record.headers[index]?.value)) return record;
    return record.newRecord(
      record.topic,
      record.kafkaPartition,
      keySchema,
      key,
      valueSchema,
      value,
      record.timestamp,
      headers,
    );
  }

  private adjustSchema(schema: Schema): Schema {
    const cached = this.schemas.get(schema);
    if (cached !== undefined) return cached;

    const name = schema.name === undefined ? undefined : this.adjustSchemaName(schema.name);
    let changed = name !== schema.name;
    let keySchema = schema.keySchema;
    let valueSchema = schema.valueSchema;
    let fields: SchemaFieldDefinition[] = [];

    if (schema.type === 'array') {
      valueSchema = this.adjustSchema(schema.valueSchema!);
      changed ||= valueSchema !== schema.valueSchema;
    } else if (schema.type === 'map') {
      keySchema = this.adjustSchema(schema.keySchema!);
      valueSchema = this.adjustSchema(schema.valueSchema!);
      changed ||= keySchema !== schema.keySchema || valueSchema !== schema.valueSchema;
    } else if (schema.type === 'struct') {
      fields = schema.fields.map((field) => {
        const fieldName = adjustAvroName(field.name, this.fieldMode, true);
        const fieldSchema = this.adjustSchema(field.schema);
        changed ||= fieldName !== field.name || fieldSchema !== field.schema;
        return { name: fieldName, schema: fieldSchema };
      });
    }

    if (!changed) {
      this.schemas.set(schema, schema);
      return schema;
    }

    const baseOptions = schemaOptions(schema, name);
    const build = (options: SchemaOptions): Schema => {
      switch (schema.type) {
        case 'array': return Schema.array(valueSchema!, options);
        case 'map': return Schema.map(keySchema!, valueSchema!, options);
        case 'struct': return Schema.struct(fields, options);
        default: return Schema.primitive(schema.type, options);
      }
    };

    let adjusted = build(baseOptions);
    this.schemas.set(schema, adjusted);
    if (schema.hasDefaultValue) {
      const defaultValue = this.adjustValue(schema, adjusted, schema.defaultValue);
      adjusted = build({ ...baseOptions, defaultValue });
      this.schemas.set(schema, adjusted);
    }
    return adjusted;
  }

  private adjustValue(schema: Schema, adjustedSchema: Schema, value: unknown): unknown {
    if (value === null) return null;
    if (schema.type === 'struct') {
      if (!(value instanceof Struct) || adjustedSchema.type !== 'struct') {
        throw new ConnectDataError('Struct schema name adjustment requires a struct value');
      }
      const adjusted = new Struct(adjustedSchema);
      schema.fields.forEach((field, index) => {
        if (!value.has(field.name)) return;
        const adjustedField = adjustedSchema.fields[index];
        if (adjustedField === undefined) throw new ConnectDataError('Adjusted struct schema is missing a field');
        adjusted.put(adjustedField.name, this.adjustValue(field.schema, adjustedField.schema, value.get(field.name)));
      });
      return adjusted;
    }
    if (schema.type === 'array') {
      if (!Array.isArray(value) || adjustedSchema.type !== 'array') {
        throw new ConnectDataError('Array schema name adjustment requires an array value');
      }
      return value.map((member) => this.adjustValue(schema.valueSchema!, adjustedSchema.valueSchema!, member));
    }
    if (schema.type === 'map') {
      if (adjustedSchema.type !== 'map') throw new ConnectDataError('Adjusted map schema is invalid');
      if (value instanceof Map) {
        return new Map([...value.entries()].map(([key, member]) => [
          this.adjustValue(schema.keySchema!, adjustedSchema.keySchema!, key),
          this.adjustValue(schema.valueSchema!, adjustedSchema.valueSchema!, member),
        ]));
      }
      if (isRecord(value)) {
        return Object.fromEntries(Object.entries(value).map(([key, member]) => [
          key,
          this.adjustValue(schema.valueSchema!, adjustedSchema.valueSchema!, member),
        ]));
      }
      throw new ConnectDataError('Map schema name adjustment requires a Map or string-keyed object');
    }
    return value;
  }

  private adjustSchemaName(name: string): string {
    const adjusted = adjustAvroName(name, this.schemaMode, false);
    if (adjusted !== name) {
      const origin = this.schemaNameOrigins.get(adjusted);
      if (origin !== undefined && origin !== name) {
        throw new ConnectDataError(`Adjusted schema name ${adjusted} collides for ${origin} and ${name}`);
      }
      this.schemaNameOrigins.set(adjusted, name);
    }
    return adjusted;
  }
}

function schemaOptions(schema: Schema, name: string | undefined): SchemaOptions {
  return {
    optional: schema.optional,
    ...(name === undefined ? {} : { name }),
    ...(schema.version === undefined ? {} : { version: schema.version }),
    ...(schema.doc === undefined ? {} : { doc: schema.doc }),
    ...(Object.keys(schema.parameters).length === 0 ? {} : { parameters: schema.parameters }),
  };
}

function adjustmentMode(value: unknown, name: string): SchemaNameAdjustmentMode {
  if (value === undefined || value === null) return 'none';
  if (typeof value !== 'string') throw new ConnectDataError(`${name} must be none, avro, or avro_unicode`);
  const normalized = value.trim().toLowerCase();
  if (normalized !== 'none' && normalized !== 'avro' && normalized !== 'avro_unicode') {
    throw new ConnectDataError(`${name} must be none, avro, or avro_unicode`);
  }
  return normalized;
}

function isUsingAvroConverter(config: Readonly<Record<string, unknown>>): boolean {
  const converterName = [config['key.converter'], config['value.converter']]
    .find((value): value is string => typeof value === 'string' && AVRO_CONVERTERS.has(value));
  if (converterName !== undefined) return true;
  return config['debezium.format.key'] === 'avro' || config['debezium.format.value'] === 'avro';
}

function adjustAvroName(name: string, mode: SchemaNameAdjustmentMode, fieldName: boolean): string {
  if (mode === 'none') return name;
  let adjusted = '';
  for (let index = 0; index < name.length; index += 1) {
    const codeUnit = name.charCodeAt(index);
    const first = index === 0;
    const valid = mode === 'avro'
      ? first
        ? isAsciiLetter(codeUnit) || codeUnit === 0x5f
        : isAsciiLetter(codeUnit) || isAsciiDigit(codeUnit) || codeUnit === 0x5f || (!fieldName && codeUnit === 0x2e)
      : isAsciiLetter(codeUnit) || (!first && isAsciiDigit(codeUnit)) || (!first && !fieldName && codeUnit === 0x2e);
    if (valid) {
      adjusted += name[index]!;
      continue;
    }
    if (mode === 'avro') {
      adjusted += '_';
      if (fieldName && first && isAsciiDigit(codeUnit)) adjusted += name[index]!;
    } else {
      const hex = codeUnit.toString(16);
      adjusted += `_u${hex.length <= 2 ? `00${hex}` : hex}`;
    }
  }
  return adjusted;
}

function isAsciiLetter(value: number): boolean {
  return (value >= 0x41 && value <= 0x5a) || (value >= 0x61 && value <= 0x7a);
}

function isAsciiDigit(value: number): boolean {
  return value >= 0x30 && value <= 0x39;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value) && !(value instanceof Uint8Array);
}
