import type { Schema } from '../connect/data.js';
import type { JdbcChangeField } from './dialect.js';
import { bindJdbcValue, type JdbcFlavor } from './values.js';

export interface JdbcColumnDefinition {
  readonly name: string;
  /** SQL that follows the column name in CREATE TABLE and ADD COLUMN. */
  readonly definition: string;
}

export interface JdbcColumnContext {
  readonly isKey: boolean;
  /** Existing rows have no value for an added column, so it can only be required when it has a default. */
  readonly isNewTable: boolean;
}

export function postgresColumnDefinition(field: JdbcChangeField, context: JdbcColumnContext): JdbcColumnDefinition {
  return columnDefinition('postgres', field, context, postgresType(field.schema));
}

export function mySqlColumnDefinition(field: JdbcChangeField, context: JdbcColumnContext): JdbcColumnDefinition {
  return columnDefinition('mysql', field, context, mySqlType(field.schema, context.isKey));
}

function columnDefinition(
  flavor: JdbcFlavor,
  field: JdbcChangeField,
  context: JdbcColumnContext,
  type: string,
): JdbcColumnDefinition {
  const defaultSql = context.isKey ? undefined : defaultLiteral(flavor, field, type);
  const required = context.isKey || (field.schema !== null && !field.schema.optional &&
    (context.isNewTable || defaultSql !== undefined));
  return Object.freeze({
    name: field.name,
    definition: type + (required ? ' NOT NULL' : ' NULL') + (defaultSql === undefined ? '' : ` DEFAULT ${defaultSql}`),
  });
}

function defaultLiteral(flavor: JdbcFlavor, field: JdbcChangeField, type: string): string | undefined {
  const schema = field.schema;
  if (schema === null || !schema.hasDefaultValue || schema.defaultValue === null) return undefined;
  if (flavor === 'mysql' && /^(?:long|json|geometry)/.test(type)) return undefined;
  const targetType = /^[a-z]+/.exec(type)![0];
  const value = bindJdbcValue(flavor, { ...field, value: schema.defaultValue }, { name: field.name, type: targetType }, 'UTC');
  if (typeof value === 'number' && !Number.isFinite(value)) return `'${value}'`;
  if (typeof value === 'number' || typeof value === 'bigint') return String(value);
  if (typeof value === 'boolean') return value ? 'TRUE' : 'FALSE';
  if (value instanceof Uint8Array) {
    const hex = Buffer.from(value).toString('hex');
    return flavor === 'postgres' ? `'\\x${hex}'` : `X'${hex}'`;
  }
  if (typeof value !== 'string') return undefined;
  const escaped = value.replaceAll("'", "''");
  return `'${flavor === 'mysql' ? escaped.replaceAll('\\', '\\\\') : escaped}'`;
}

function postgresType(schema: Schema | null): string {
  switch (schema?.name) {
    case 'org.apache.kafka.connect.data.Decimal': return decimalType(schema, 'numeric', 1000);
    case 'io.debezium.data.VariableScaleDecimal': return 'numeric';
    case 'org.apache.kafka.connect.data.Date':
    case 'io.debezium.time.Date': return 'date';
    case 'org.apache.kafka.connect.data.Time':
    case 'io.debezium.time.Time':
    case 'io.debezium.time.MicroTime':
    case 'io.debezium.time.NanoTime': return 'time(6)';
    case 'org.apache.kafka.connect.data.Timestamp':
    case 'io.debezium.time.Timestamp':
    case 'io.debezium.time.MicroTimestamp':
    case 'io.debezium.time.NanoTimestamp': return 'timestamp(6)';
    case 'io.debezium.time.ZonedTimestamp': return 'timestamptz(6)';
    case 'io.debezium.time.ZonedTime': return 'timetz(6)';
    case 'io.debezium.time.Interval':
    case 'io.debezium.time.MicroDuration':
    case 'io.debezium.time.NanoDuration': return 'interval';
    case 'io.debezium.data.Json': return 'json';
    case 'io.debezium.data.Uuid': return 'uuid';
    case 'io.debezium.data.Xml': return 'xml';
    case 'io.debezium.data.Bits': {
      const length = Number(schema.parameters.length);
      return length > 0 && length <= 83_886_080 ? `bit(${length})` : 'varbit';
    }
    case 'io.debezium.data.geometry.Point': return 'point';
    case 'io.debezium.data.geometry.Circle': return 'circle';
    case 'io.debezium.data.geometry.Line': return 'line';
    case 'io.debezium.data.geometry.Geometry': return 'geometry';
    case 'io.debezium.data.geometry.Geography': return 'geography';
    case 'io.debezium.data.DoubleVector': return 'vector';
    case 'io.debezium.data.FloatVector': return 'halfvec';
  }
  switch (schema?.type) {
    case 'int8':
    case 'int16': return 'smallint';
    case 'int32': return 'integer';
    case 'int64': return 'bigint';
    case 'float32': return 'real';
    case 'float64': return 'double precision';
    case 'boolean': return 'boolean';
    case 'bytes': return 'bytea';
    case 'array': {
      const element = postgresType(schema.valueSchema!);
      return element.endsWith('[]') ? element : `${element}[]`;
    }
    case 'map':
    case 'struct': return 'jsonb';
    default: return 'text';
  }
}

function mySqlType(schema: Schema | null, isKey: boolean): string {
  switch (schema?.name) {
    case 'org.apache.kafka.connect.data.Decimal': return decimalType(schema, 'decimal', 65);
    case 'io.debezium.data.VariableScaleDecimal': return 'decimal(65,30)';
    case 'org.apache.kafka.connect.data.Date':
    case 'io.debezium.time.Date': return 'date';
    case 'org.apache.kafka.connect.data.Time':
    case 'io.debezium.time.Time':
    case 'io.debezium.time.MicroTime':
    case 'io.debezium.time.NanoTime':
    case 'io.debezium.time.ZonedTime': return 'time(6)';
    case 'org.apache.kafka.connect.data.Timestamp':
    case 'io.debezium.time.Timestamp':
    case 'io.debezium.time.MicroTimestamp':
    case 'io.debezium.time.NanoTimestamp':
    case 'io.debezium.time.ZonedTimestamp': return 'datetime(6)';
    case 'io.debezium.data.Json': return 'json';
    case 'io.debezium.data.Uuid': return 'char(36)';
    case 'io.debezium.data.Bits': {
      const length = Number(schema.parameters.length);
      return length > 0 && length <= 64 ? `bit(${length})` : 'longblob';
    }
    case 'io.debezium.data.geometry.Point':
    case 'io.debezium.data.geometry.Geometry':
    case 'io.debezium.data.geometry.Geography': return 'geometry';
  }
  switch (schema?.type) {
    case 'int8': return 'tinyint';
    case 'int16': return 'smallint';
    case 'int32': return 'int';
    case 'int64': return 'bigint';
    case 'float32': return 'float';
    case 'float64': return 'double';
    case 'boolean': return 'tinyint(1)';
    case 'bytes': return isKey ? 'varbinary(255)' : 'longblob';
    case 'array':
    case 'map':
    case 'struct': return 'json';
    default: {
      if (!isKey) return 'longtext';
      const length = Number(schema?.parameters['__debezium.source.column.length']);
      // A case-insensitive key would merge source rows whose keys differ only by case.
      return `varchar(${length > 0 && length <= 768 ? length : 255}) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin`;
    }
  }
}

function decimalType(schema: Schema, type: string, maximumPrecision: number): string {
  const scale = Number(schema.parameters.scale ?? 0);
  const precision = Number(schema.parameters['connect.decimal.precision'] ?? Number.NaN);
  if (scale >= 0 && precision >= Math.max(scale, 1) && precision <= maximumPrecision) return `${type}(${precision},${scale})`;
  if (type === 'numeric') return 'numeric';
  return `decimal(65,${Math.min(Math.max(scale, 0), 30)})`;
}
