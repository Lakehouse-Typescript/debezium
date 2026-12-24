import { ConnectDataError, Struct, type Schema } from '../connect/data.js';
import { decimalText, isoDate, isoTime, isoTimestamp } from '../jdbc/values.js';

const DECIMAL = 'org.apache.kafka.connect.data.Decimal';
const VARIABLE_SCALE_DECIMAL = 'io.debezium.data.VariableScaleDecimal';

const { rawJSON, isRawJSON } = JSON as unknown as {
  readonly rawJSON: (text: string) => unknown;
  readonly isRawJSON: (value: unknown) => boolean;
};

/** Converts a Connect value to JSON as the Debezium Elasticsearch sink writes it: exact numbers, and ISO 8601 text for temporal types. */
export function toJsonValue(value: unknown, schema?: Schema | null): unknown {
  if (value === null || value === undefined || isRawJSON(value)) return value;
  const decimal = decimalValueText(value, schema);
  if (decimal !== null) return decimalNumber(decimal);
  if (value instanceof Struct) {
    return Object.fromEntries(value.entries().map(([name, child]) => [name, toJsonValue(child, value.schema.field(name)?.schema)]));
  }
  if (value instanceof Map) {
    return Object.fromEntries([...value.entries()].map(([name, child]) => [String(name), toJsonValue(child, schema?.valueSchema)]));
  }
  if (value instanceof Uint8Array) return Buffer.from(value).toString('base64');
  if (typeof value === 'bigint' || typeof value === 'number') return temporalText(value, schema?.name) ?? jsonNumber(value, schema);
  if (value instanceof Date) return value.toISOString();
  if (Array.isArray(value)) return value.map((member) => toJsonValue(member, schema?.valueSchema));
  if (isObject(value)) return Object.fromEntries(Object.entries(value).map(([name, child]) => [name, toJsonValue(child, schema?.valueSchema)]));
  return value;
}

export function stringifyIdPart(value: unknown, schema?: Schema | null): string {
  const decimal = decimalValueText(value, schema);
  if (decimal !== null) return decimal;
  if (value instanceof Uint8Array) return Buffer.from(value).toString('base64');
  if (value instanceof Date) return value.toISOString();
  if (typeof value !== 'object') return String(value);
  const json = JSON.stringify(toJsonValue(value, schema));
  if (json === undefined) throw new ConnectDataError('Document ID field cannot be serialized');
  return json;
}

export function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value) && !(value instanceof Uint8Array) &&
    !(value instanceof Date) && !isRawJSON(value);
}

function decimalValueText(value: unknown, schema: Schema | null | undefined): string | null {
  if (schema?.name === DECIMAL && value instanceof Uint8Array) {
    return decimalText(value, Number(schema.parameters['scale'] ?? 0));
  }
  if (value instanceof Struct && value.schema.name === VARIABLE_SCALE_DECIMAL) {
    const unscaled = value.get<unknown>('value');
    const scale = value.get<unknown>('scale');
    if (unscaled instanceof Uint8Array && typeof scale === 'number') return decimalText(unscaled, scale);
  }
  return null;
}

/** Keeps the text of a decimal that a double or an Elasticsearch long cannot hold. */
function decimalNumber(text: string): unknown {
  if (!text.includes('.')) {
    const integer = BigInt(text);
    return BigInt.asIntN(64, integer) === integer ? jsonNumber(integer) : text;
  }
  const number = Number(text);
  const digits = (decimal: string): string => decimal.replace(/e.*$/, '').replace(/[-.]/g, '').replace(/^0+|0+$/g, '');
  return digits(text) === digits(number.toExponential()) ? number : text;
}

function jsonNumber(value: bigint | number, schema?: Schema | null): unknown {
  if (typeof value === 'bigint') return Number.isSafeInteger(Number(value)) ? Number(value) : rawJSON(value.toString());
  if (schema?.type !== 'float32') return value;
  for (let precision = 1; precision < 9; precision++) {
    const candidate = Number(value.toPrecision(precision));
    if (Math.fround(candidate) === Math.fround(value)) return candidate;
  }
  return value;
}

function temporalText(value: bigint | number, schemaName: string | undefined): string | null {
  if (schemaName === undefined || (typeof value === 'number' && !Number.isSafeInteger(value))) return null;
  switch (schemaName) {
    case 'org.apache.kafka.connect.data.Date':
    case 'io.debezium.time.Date': return isoDate(BigInt(value));
    case 'org.apache.kafka.connect.data.Time':
    case 'io.debezium.time.Time': return isoTime(BigInt(value) * 1_000_000n);
    case 'io.debezium.time.MicroTime': return isoTime(BigInt(value) * 1_000n);
    case 'io.debezium.time.NanoTime': return isoTime(BigInt(value));
    case 'org.apache.kafka.connect.data.Timestamp':
    case 'io.debezium.time.Timestamp': return isoTimestamp(BigInt(value) * 1_000_000n);
    case 'io.debezium.time.MicroTimestamp': return isoTimestamp(BigInt(value) * 1_000n);
    case 'io.debezium.time.NanoTimestamp': return isoTimestamp(BigInt(value));
    default: return null;
  }
}
