import { ConnectDataError, Schema, Struct } from '../connect/data.js';
import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';
import { JavaSimpleDateFormat } from './java-simple-date-format.js';

const CONNECT_DATE = 'org.apache.kafka.connect.data.Date';
const CONNECT_TIME = 'org.apache.kafka.connect.data.Time';
const CONNECT_TIMESTAMP = 'org.apache.kafka.connect.data.Timestamp';
const DAY_MILLISECONDS = 86_400_000;
const TIME_PRECISIONS = new Set(['seconds', 'milliseconds', 'microseconds', 'nanoseconds']);

export type TimestampConverterTarget = 'key' | 'value';
export type TimestampConverterType = 'string' | 'unix' | 'Date' | 'Time' | 'Timestamp';
type InputType = 'string' | 'unix' | 'Date' | 'Time' | 'Timestamp';

/** Kafka Connect TimestampConverter for a record key or value. */
export class TimestampConverter<R extends ConnectRecord<R>> implements Transformation<R> {
  private field = '';
  private targetType: TimestampConverterType = 'Timestamp';
  private precision = 'milliseconds';
  private replaceNullWithDefault = true;
  private formatter: JavaSimpleDateFormat | undefined;

  constructor(private readonly target: TimestampConverterTarget, config: Readonly<Record<string, unknown>> = {}) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    this.field = stringConfig(config, 'field', '');
    const targetType = stringConfig(config, 'target.type');
    if (!['string', 'unix', 'Date', 'Time', 'Timestamp'].includes(targetType)) {
      throw new ConnectDataError('target.type must be string, unix, Date, Time, or Timestamp');
    }
    this.targetType = targetType as TimestampConverterType;
    this.precision = stringConfig(config, 'unix.precision', 'milliseconds');
    if (!TIME_PRECISIONS.has(this.precision)) {
      throw new ConnectDataError('unix.precision must be seconds, milliseconds, microseconds, or nanoseconds');
    }
    this.replaceNullWithDefault = booleanConfig(config, 'replace.null.with.default', true);
    const format = stringConfig(config, 'format', '');
    if ((this.targetType === 'string' || format.length > 0)) {
      if (format.length === 0) throw new ConnectDataError('format is required when target.type is string');
      this.formatter = new JavaSimpleDateFormat(format, 'UTC');
    } else {
      this.formatter = undefined;
    }
  }

  apply(record: R): R | null {
    const schema = this.target === 'key' ? record.keySchema : record.valueSchema;
    const value = this.target === 'key' ? record.key : record.value;
    const newSchema = schema === null ? null : this.updateSchema(schema);
    let converted: unknown;
    if (this.field.length > 0 && schema?.type === 'struct') {
      converted = this.convertStruct(value, schema, newSchema!);
    } else if (this.field.length > 0) {
      converted = this.convertMapField(value, schema);
    } else {
      if (schema?.type === 'struct') throw new ConnectDataError('TimestampConverter requires field when the record value is a struct');
      converted = convertTimestamp(value, inputType(schema), this.targetType, this.precision, this.formatter);
    }
    return this.newRecord(record, newSchema, converted);
  }

  close(): void {}

  private newRecord(record: R, schema: Schema | null, value: unknown): R {
    return this.target === 'key'
      ? record.newRecord(record.topic, record.kafkaPartition, schema, value, record.valueSchema, record.value,
        record.timestamp, record.headers)
      : record.newRecord(record.topic, record.kafkaPartition, record.keySchema, record.key, schema, value,
        record.timestamp, record.headers);
  }

  private updateSchema(schema: Schema): Schema {
    if (this.field.length === 0) return targetSchema(this.targetType, schema.optional);
    if (schema.type !== 'struct') {
      throw new ConnectDataError('TimestampConverter field conversion requires a struct schema');
    }
    const fields = schema.fields.map((field) => field.name === this.field
      ? { name: field.name, schema: targetSchema(this.targetType, field.schema.optional) }
      : { name: field.name, schema: field.schema });
    const options = {
      ...(schema.name === undefined ? {} : { name: schema.name }),
      ...(schema.version === undefined ? {} : { version: schema.version }),
      ...(schema.doc === undefined ? {} : { doc: schema.doc }),
      ...(schema.optional ? { optional: true } : {}),
      ...(Object.keys(schema.parameters).length === 0 ? {} : { parameters: schema.parameters }),
    };
    const withoutDefault = Schema.struct(fields, options);
    if (!schema.hasDefaultValue) return withoutDefault;
    if (!(schema.defaultValue instanceof Struct)) {
      throw new ConnectDataError('TimestampConverter cannot convert a non-struct schema default');
    }
    const updatedDefault = this.convertStruct(schema.defaultValue, schema, withoutDefault);
    return Schema.struct(fields, { ...options, defaultValue: updatedDefault });
  }

  private convertStruct(value: unknown, sourceSchema: Schema, destinationSchema: Schema): Struct | null {
    if (value === null) return null;
    if (!(value instanceof Struct)) throw new ConnectDataError('TimestampConverter expected a struct value');
    const output = new Struct(destinationSchema);
    for (const sourceField of sourceSchema.fields) {
      let fieldValue = value.has(sourceField.name) ? value.get(sourceField.name) : undefined;
      if ((fieldValue === undefined || fieldValue === null) && this.replaceNullWithDefault && sourceField.schema.hasDefaultValue) {
        fieldValue = sourceField.schema.defaultValue;
      }
      if (fieldValue === undefined) continue;
      const converted = sourceField.name === this.field
        ? convertTimestamp(fieldValue, inputType(sourceField.schema), this.targetType, this.precision, this.formatter)
        : fieldValue;
      output.put(sourceField.name, converted);
    }
    return output;
  }

  private convertMapField(value: unknown, schema: Schema | null): unknown {
    if (value === null) return null;
    if (value instanceof Map) {
      const output = new Map(value);
      const raw = value.get(this.field) ?? null;
      const fieldSchema = schema?.field(this.field)?.schema ?? null;
      output.set(this.field, convertTimestamp(raw, inputType(fieldSchema), this.targetType, this.precision, this.formatter));
      return output;
    }
    if (!isRecord(value)) throw new ConnectDataError('TimestampConverter field conversion requires a map or struct');
    const output = { ...value };
    const raw = Object.hasOwn(value, this.field) ? value[this.field] : null;
    const fieldSchema = schema?.field(this.field)?.schema ?? null;
    output[this.field] = convertTimestamp(raw, inputType(fieldSchema), this.targetType, this.precision, this.formatter);
    return output;
  }
}

export class TimestampConverterKey<R extends ConnectRecord<R>> extends TimestampConverter<R> {
  constructor(config: Readonly<Record<string, unknown>> = {}) {
    super('key', config);
  }
}

export class TimestampConverterValue<R extends ConnectRecord<R>> extends TimestampConverter<R> {
  constructor(config: Readonly<Record<string, unknown>> = {}) {
    super('value', config);
  }
}

function convertTimestamp(
  value: unknown,
  sourceType: InputType | undefined,
  targetType: TimestampConverterType,
  precision: string,
  formatter: JavaSimpleDateFormat | undefined,
): unknown {
  if (value === null || value === undefined) return null;
  const inputType = sourceType ?? inferInputType(value);
  let date: Date;
  if (inputType === 'string') {
    if (typeof value !== 'string') throw new ConnectDataError('TimestampConverter string input must be a string');
    if (formatter === undefined) throw new ConnectDataError('format is required when converting string timestamps');
    date = formatter.parse(value);
  } else if (inputType === 'Timestamp') {
    date = dateFromMilliseconds(integerValue(value, 'Timestamp'));
  } else if (inputType === 'Date') {
    if (value instanceof Date) date = value;
    else date = dateFromMilliseconds(integerValue(value, 'Date') * BigInt(DAY_MILLISECONDS));
  } else if (inputType === 'Time') {
    if (value instanceof Date) date = value;
    else date = dateFromMilliseconds(integerValue(value, 'Time'));
  } else {
    date = dateFromUnix(value, precision);
  }

  if (!Number.isFinite(date.getTime())) throw new ConnectDataError('Timestamp is outside the supported date range');
  switch (targetType) {
    case 'string':
      if (formatter === undefined) throw new ConnectDataError('format is required when target.type is string');
      return formatter.format(date);
    case 'unix': {
      const milliseconds = BigInt(date.getTime());
      switch (precision) {
        case 'seconds': return milliseconds / 1_000n;
        case 'microseconds': return milliseconds * 1_000n;
        case 'nanoseconds': return milliseconds * 1_000_000n;
        default: return milliseconds;
      }
    }
    case 'Date': return Math.floor(date.getTime() / DAY_MILLISECONDS);
    case 'Time': {
      const hour = date.getUTCHours();
      const minute = date.getUTCMinutes();
      const second = date.getUTCSeconds();
      return ((hour * 60 + minute) * 60 + second) * 1_000 + date.getUTCMilliseconds();
    }
    case 'Timestamp': return BigInt(date.getTime());
  }
}

function inputType(schema: Schema | null): InputType | undefined {
  if (schema?.name === CONNECT_DATE) return 'Date';
  if (schema?.name === CONNECT_TIME) return 'Time';
  if (schema?.name === CONNECT_TIMESTAMP) return 'Timestamp';
  if (schema?.type === 'string') return 'string';
  return undefined;
}

function inferInputType(value: unknown): InputType {
  if (typeof value === 'string') return 'string';
  if (typeof value === 'number' || typeof value === 'bigint') return 'unix';
  if (value instanceof Date) return 'Timestamp';
  throw new ConnectDataError(`Cannot infer timestamp type from ${describeType(value)}`);
}

function dateFromUnix(value: unknown, precision: string): Date {
  const numeric = integerValue(value, 'Unix timestamp');
  let milliseconds: bigint;
  switch (precision) {
    case 'seconds': milliseconds = numeric * 1_000n; break;
    case 'microseconds': milliseconds = numeric / 1_000n; break;
    case 'nanoseconds': milliseconds = numeric / 1_000_000n; break;
    default: milliseconds = numeric;
  }
  return dateFromMilliseconds(milliseconds);
}

function dateFromMilliseconds(milliseconds: bigint): Date {
  const numeric = Number(milliseconds);
  if (!Number.isSafeInteger(numeric)) throw new ConnectDataError('Timestamp milliseconds exceed JavaScript Date precision');
  const date = new Date(numeric);
  if (!Number.isFinite(date.getTime())) throw new ConnectDataError('Timestamp is outside the supported date range');
  return date;
}

function integerValue(value: unknown, label: string): bigint {
  if (typeof value === 'bigint') return value;
  if (typeof value === 'number' && Number.isSafeInteger(value)) return BigInt(value);
  throw new ConnectDataError(`${label} must be a bigint or safe integer number`);
}

function targetSchema(type: TimestampConverterType, optional: boolean): Schema {
  const options = optional ? { optional: true } : {};
  switch (type) {
    case 'string': return Schema.primitive('string', options);
    case 'unix': return Schema.primitive('int64', options);
    case 'Date': return Schema.primitive('int32', { name: CONNECT_DATE, version: 1, ...options });
    case 'Time': return Schema.primitive('int32', { name: CONNECT_TIME, version: 1, ...options });
    case 'Timestamp': return Schema.primitive('int64', { name: CONNECT_TIMESTAMP, version: 1, ...options });
  }
}

function stringConfig(config: Readonly<Record<string, unknown>>, name: string, fallback?: string): string {
  const value = config[name];
  if (value === undefined && fallback !== undefined) return fallback;
  if (typeof value !== 'string') throw new ConnectDataError(`${name} must be a string`);
  return value;
}

function booleanConfig(config: Readonly<Record<string, unknown>>, name: string, fallback: boolean): boolean {
  const value = config[name];
  if (value === undefined || value === null) return fallback;
  if (typeof value === 'boolean') return value;
  if (typeof value === 'string' && /^(true|false)$/i.test(value)) return value.toLowerCase() === 'true';
  throw new ConnectDataError(`${name} must be true or false`);
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value) &&
    !(value instanceof Date) && !(value instanceof Uint8Array);
}

function describeType(value: unknown): string {
  if (value === null) return 'null';
  if (Array.isArray(value)) return 'array';
  return typeof value;
}
