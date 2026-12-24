import { Schema } from './data.js';

export const DECIMAL_SCHEMA_NAME = 'org.apache.kafka.connect.data.Decimal';
export const VARIABLE_SCALE_DECIMAL_SCHEMA_NAME = 'io.debezium.data.VariableScaleDecimal';

/** Kafka Connect's Decimal: the unscaled value as big-endian two's complement bytes, with the scale in the schema. */
export function decimalSchema(
  scale: number,
  options: { readonly optional?: boolean; readonly precision?: number } = {},
): Schema {
  return Schema.primitive('bytes', {
    name: DECIMAL_SCHEMA_NAME,
    version: 1,
    optional: options.optional ?? false,
    parameters: {
      scale: String(scale),
      ...(options.precision === undefined ? {} : { 'connect.decimal.precision': String(options.precision) }),
    },
  });
}

/** Debezium's decimal for columns whose scale varies from value to value. */
export function variableScaleDecimalSchema(optional = false): Schema {
  return Schema.struct([
    { name: 'scale', schema: Schema.INT32_SCHEMA },
    { name: 'value', schema: Schema.BYTES_SCHEMA },
  ], {
    name: VARIABLE_SCALE_DECIMAL_SCHEMA_NAME,
    version: 1,
    optional,
    doc: 'Variable scaled decimal',
  });
}
