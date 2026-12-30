import { ConnectDataError, Schema, type SchemaOptions } from '../data.js';
import { DECIMAL_SCHEMA_NAME } from '../decimal.js';

// Database timestamps without a time zone are wall-clock readings. Kafka Connect's
// Timestamp is an instant. A binlog MicroTime can be a signed duration.
const temporal = [
  ['int32', 'org.apache.kafka.connect.data.Date', 'date'],
  ['int32', 'org.apache.kafka.connect.data.Time', 'time-millis'],
  ['int64', 'org.apache.kafka.connect.data.Timestamp', 'timestamp-millis'],
  ['int32', 'io.debezium.time.Date', 'date'],
  ['int32', 'io.debezium.time.Time', 'time-millis'],
  ['int64', 'io.debezium.time.Timestamp', 'local-timestamp-millis'],
  ['int64', 'io.debezium.time.MicroTimestamp', 'local-timestamp-micros'],
  ['int64', 'io.debezium.time.NanoTimestamp', 'local-timestamp-nanos'],
] as const;

export function avroLogicalType(schema: Schema): Record<string, unknown> {
  if (schema.type === 'bytes' && schema.name === DECIMAL_SCHEMA_NAME) {
    const scale = Number(schema.parameters['scale'] ?? 0);
    const precision = Number(schema.parameters['connect.decimal.precision'] ?? schema.parameters['precision'] ?? 38);
    if (!Number.isSafeInteger(scale) || scale < 0) {
      throw new ConnectDataError('Decimal scale must be a non-negative integer');
    }
    if (!Number.isSafeInteger(precision) || precision < 1) {
      throw new ConnectDataError('Decimal precision must be a positive integer');
    }
    // PostgreSQL allows NUMERIC(2,4). Avro needs at least four digits to carry that scale.
    return { logicalType: 'decimal', scale, precision: Math.max(precision, scale) };
  }
  const mapping = temporal.find(([type, name]) => name === schema.name && type === schema.type);
  return mapping ? { logicalType: mapping[2] } : {};
}

export function connectLogicalType(
  definition: Record<string, unknown>, options: SchemaOptions,
): Schema | undefined {
  const { type, logicalType } = definition;
  if (logicalType === 'decimal' && (type === 'bytes' || type === 'fixed')) {
    const { precision, scale = 0, size } = definition;
    if (typeof precision !== 'number' || !Number.isSafeInteger(precision) || precision < 1 ||
      typeof scale !== 'number' || !Number.isSafeInteger(scale) || scale < 0 || scale > precision) {
      return undefined;
    }
    if (type === 'fixed' && (typeof size !== 'number' || precision > Math.floor((8 * size - 1) * Math.LOG10E * Math.LN2))) {
      return undefined;
    }
    return Schema.primitive('bytes', {
      ...options,
      name: DECIMAL_SCHEMA_NAME,
      version: options.version ?? 1,
      parameters: {
        ...options.parameters, scale: String(scale), precision: String(precision),
        'connect.decimal.precision': String(precision),
      },
    });
  }
  const mapping = temporal.find(([connectType, , logical]) =>
    logical === logicalType && type === (connectType === 'int64' ? 'long' : 'int'));
  if (mapping) {
    return Schema.primitive(mapping[0], { ...options, name: mapping[1], version: options.version ?? 1 });
  }
  return undefined;
}
