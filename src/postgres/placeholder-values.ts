import { createHash } from 'node:crypto';
import { Schema, Struct } from '../connect/data.js';
import { Circle, Geography, Geometry, Line, Point } from '../connect/geometry.js';
import { VARIABLE_SCALE_DECIMAL_SCHEMA_NAME } from '../connect/decimal.js';

/**
 * The value that marks an unchanged TOAST column, in the type of the column. Like Debezium, returns null for types
 * in which no value could be told apart from real data, such as numbers.
 */
export function unavailableConnectValue(schema: Schema, placeholder: string, isHstore = false): unknown {
  const bytes = placeholder.startsWith('hex:')
    ? Buffer.from(placeholder.slice(4), 'hex')
    : Buffer.from(placeholder, 'utf8');
  if (schema.type === 'array') {
    const element = schema.valueSchema!;
    // Debezium spells the placeholder out as one number per byte in integer arrays.
    if (element.type === 'int32' && (element.name === undefined || element.name === 'io.debezium.time.Date')) {
      return [...bytes];
    }
    if (element.type === 'int64' && element.name === undefined) return [...bytes].map(BigInt);
    const value = unavailableConnectValue(element, placeholder, isHstore);
    return value === null ? null : [value];
  }
  if (schema.type === 'map') return { [bytes.toString('utf8')]: bytes.toString('utf8') };
  if (schema.type === 'bytes') return schema.name === undefined ? bytes : null;
  if (schema.type !== 'string') return null;
  const text = bytes.toString('utf8');
  switch (schema.name) {
    case 'io.debezium.data.Json':
      // An hstore has to stay a JSON object, so the placeholder is both its key and its value.
      return isHstore ? JSON.stringify({ [text]: text }) : text;
    case undefined:
    case 'io.debezium.data.Xml':
    case 'io.debezium.data.Ltree':
    case 'io.debezium.data.Tsvector':
    case 'io.debezium.data.Enum':
      return text;
    case 'io.debezium.data.Uuid':
      return nameUuid(bytes);
    default:
      return null;
  }
}

/** The value Debezium reports for a required column that a partial row image leaves out. */
export function zeroConnectValue(schema: Schema): unknown {
  switch (schema.name) {
    case 'io.debezium.time.ZonedTimestamp': return '1970-01-01T00:00:00Z';
    case 'io.debezium.time.ZonedTime': return '00:00:00Z';
    case 'io.debezium.time.IsoDate': return '1970-01-01Z';
    case 'io.debezium.time.IsoTime': return '00:00:00Z';
    case 'io.debezium.time.IsoTimestamp': return '1970-01-01T00:00:00Z';
    case 'io.debezium.time.Interval': return 'P0Y0M0DT0H0M0S';
    case 'org.apache.kafka.connect.data.Decimal': return Buffer.alloc(1);
    case VARIABLE_SCALE_DECIMAL_SCHEMA_NAME: return new Struct(schema).put('scale', 0).put('value', Buffer.alloc(1));
    case 'io.debezium.data.SparseDoubleVector': return new Struct(schema).put('dimensions', 0).put('vector', new Map());
    case Point.LOGICAL_NAME: return Point.createValue(schema, 0, 0);
    case Line.LOGICAL_NAME: return Line.createValue(schema, 0, 0, 0);
    case Circle.LOGICAL_NAME: return Circle.createValue(schema, 0, 0, 0);
    case Geography.LOGICAL_NAME: return Geography.createValue(schema, EMPTY_GEOMETRY_WKB);
    case Geometry.LOGICAL_NAME: return Geometry.createValue(schema, EMPTY_GEOMETRY_WKB);
  }
  switch (schema.type) {
    case 'int8':
    case 'int16':
    case 'int32':
    case 'float32':
    case 'float64': return 0;
    case 'int64': return 0n;
    case 'boolean': return false;
    case 'string': return '';
    case 'bytes': return Buffer.alloc(0);
    case 'array': return [];
    case 'map': return new Map();
    case 'struct': return null;
  }
}

/** GEOMETRYCOLLECTION EMPTY in little-endian WKB. */
const EMPTY_GEOMETRY_WKB = Buffer.from([1, 7, 0, 0, 0, 0, 0, 0, 0]);

/** Java's UUID.nameUUIDFromBytes, which Debezium uses to fit the placeholder into a UUID column. */
function nameUuid(name: Uint8Array): string {
  const hash = createHash('md5').update(name).digest();
  hash[6] = (hash[6]! & 0x0f) | 0x30;
  hash[8] = (hash[8]! & 0x3f) | 0x80;
  const hex = hash.toString('hex');
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}
