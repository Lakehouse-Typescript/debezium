import type { SchemaChangeColumn } from '../connect/schema-change.js';

const INTEGER_TYPES = new Set(['tinyint', 'smallint', 'mediumint', 'int', 'bigint']);
const TEXT_TYPES = ['tinytext', 'text', 'mediumtext', 'longtext'] as const;
const BLOB_TYPES = ['tinyblob', 'blob', 'mediumblob', 'longblob'] as const;
const LARGE_TYPE_LIMITS = [255, 65_535, 16_777_215, 4_294_967_295] as const;

const CHARSET_MAX_BYTES: ReadonlyMap<string, number> = new Map([
  ['utf8mb4', 4], ['utf32', 4], ['utf16', 4], ['utf16le', 4], ['gb18030', 4],
  ['utf8', 3], ['utf8mb3', 3], ['ujis', 3], ['eucjpms', 3],
  ['big5', 2], ['cp932', 2], ['euckr', 2], ['gb2312', 2], ['gbk', 2], ['sjis', 2], ['ucs2', 2],
]);

export function charsetMaxBytes(charset: string | null | undefined): number {
  return CHARSET_MAX_BYTES.get(charset ?? '') ?? 1;
}

/** Picks the TEXT or BLOB variant the server uses for the given size, as it does for `TEXT(n)`. */
export function largeObjectType(kind: 'text' | 'blob', bytes: number): string {
  const index = LARGE_TYPE_LIMITS.findIndex((limit) => bytes <= limit);
  return (kind === 'text' ? TEXT_TYPES : BLOB_TYPES)[index < 0 ? 3 : index]!;
}

export function largeObjectBytes(typeName: string): number | null {
  const index = Math.max(TEXT_TYPES.indexOf(typeName as never), BLOB_TYPES.indexOf(typeName as never));
  return index < 0 ? null : LARGE_TYPE_LIMITS[index]!;
}

export function isCharacterType(typeName: string): boolean {
  return typeName === 'char' || typeName === 'varchar' || typeName === 'enum' || typeName === 'set' ||
    TEXT_TYPES.includes(typeName as never);
}

export interface BinlogColumnDefinition {
  readonly name: string;
  /** The type as INFORMATION_SCHEMA.COLUMNS.COLUMN_TYPE prints it. */
  readonly columnType: string;
  readonly charsetName: string | null;
  readonly optional: boolean;
  readonly autoIncremented: boolean;
  readonly generated: boolean;
  readonly comment: string | null;
  /** The literal default, or CURRENT_TIMESTAMP; null when there is none or when it is an expression. */
  readonly defaultValueExpression: string | null;
}

/** Builds the stored form of a column, so that a table read from the server and one derived from DDL are equal. */
export function binlogColumn(definition: BinlogColumnDefinition, position: number): SchemaChangeColumn {
  const typeName = mysqlDataTypeName(definition.columnType);
  const typeExpression = normalizeColumnType(definition.columnType, typeName);
  const length = columnLength(typeExpression, typeName);
  const scale = mysqlColumnScale(typeExpression);
  return Object.freeze({
    name: definition.name,
    jdbcType: mysqlJdbcType(typeName),
    typeName,
    typeExpression,
    charsetName: definition.charsetName,
    ...(length === null ? {} : { length }),
    ...(scale === null ? {} : { scale }),
    position,
    optional: definition.optional,
    autoIncremented: definition.autoIncremented,
    generated: definition.generated,
    comment: definition.comment,
    defaultValueExpression: definition.defaultValueExpression === null
      ? null
      : canonicalDefault(typeExpression, typeName, definition.defaultValueExpression),
    enumValues: parseEnumValues(definition.columnType),
  });
}

/** Servers before MySQL 8.0.19 and MariaDB print a display width that says nothing about the values. */
function normalizeColumnType(columnType: string, typeName: string): string {
  if (INTEGER_TYPES.has(typeName) && !/zerofill/i.test(columnType) && !/^tinyint\(1\)$/i.test(columnType)) {
    return columnType.replace(/\(\d+\)/, '');
  }
  return typeName === 'year' ? 'year' : columnType;
}

/** Writes a default the way INFORMATION_SCHEMA does, whatever form the DDL statement used. */
function canonicalDefault(columnType: string, typeName: string, value: string): string {
  if (/^CURRENT_TIMESTAMP(?:\(\d\))?$/i.test(value) && (typeName === 'datetime' || typeName === 'timestamp')) return value;
  const hex = /^0x((?:[0-9a-f]{2})*)$/i.exec(value)?.[1];
  const bits = /^b'([01]*)'$/i.exec(value)?.[1];
  switch (typeName) {
    case 'bit': {
      if (bits !== undefined) return `b'${bits.replace(/^0+(?=.)/, '')}'`;
      return hex !== undefined || /^\d+$/.test(value) ? `b'${BigInt(value).toString(2)}'` : value;
    }
    case 'binary':
    case 'varbinary': return hex === undefined ? `0x${Buffer.from(value, 'utf8').toString('hex').toUpperCase()}` : value;
    case 'decimal': return roundDecimal(value, mysqlColumnScale(columnType) ?? 0);
    case 'float':
    case 'double': return /\d/.test(value) && Number.isFinite(Number(value)) ? String(Number(value)) : value;
    case 'year': {
      const year = Number(value);
      if (!Number.isInteger(year)) return value;
      // A number 0 is the year 0000; two-digit years cover 1970 to 2069.
      return year === 0 || year > 99 ? String(year).padStart(4, '0') : String(year + (year < 70 ? 2000 : 1900));
    }
    case 'date':
    case 'datetime':
    case 'timestamp': return canonicalDate(columnType, typeName, value);
    case 'time': {
      const text = value.replace(/^(-?)(\d{1,7})(?=\.|$)/, (_match, sign: string, digits: string) =>
        `${sign}${digits.padStart(6, '0').replace(/(\d\d)(\d\d)$/, ':$1:$2')}`);
      const parts = /^(-?)(\d+):(\d+)(?::(\d+)(\.\d+)?)?$/.exec(text);
      if (parts === null) return value;
      const [, sign, hour, minute, second = '0', fraction = ''] = parts;
      return `${sign}${hour!.padStart(2, '0')}:${minute!.padStart(2, '0')}:${second.padStart(2, '0')}` +
        timeFraction(columnType, fraction);
    }
    case 'enum':
    case 'set': return value.replace(/ +$/, '');
    default:
      if (INTEGER_TYPES.has(typeName)) return /^-?\d+$/.test(value) ? String(BigInt(value)) : roundDecimal(value, 0);
      return hex === undefined || !isCharacterType(typeName) ? value : Buffer.from(hex, 'hex').toString('utf8');
  }
}

function canonicalDate(columnType: string, typeName: string, value: string): string {
  const parts = /^(\d{4})\D(\d{1,2})\D(\d{1,2})(?:[ T](\d{1,2}):(\d{1,2})(?::(\d{1,2})(\.\d+)?)?)?$/.exec(value) ??
    /^(\d{4})(\d{2})(\d{2})(?:(\d{2})(\d{2})(\d{2})(\.\d+)?)?$/.exec(value);
  if (parts === null) return value;
  const [, year, month, day, hour = '0', minute = '0', second = '0', fraction = ''] = parts;
  const date = `${year}-${month!.padStart(2, '0')}-${day!.padStart(2, '0')}`;
  if (typeName === 'date') return date;
  return `${date} ${hour.padStart(2, '0')}:${minute.padStart(2, '0')}:${second.padStart(2, '0')}` +
    timeFraction(columnType, fraction);
}

function timeFraction(columnType: string, fraction: string): string {
  const precision = mysqlColumnLength(columnType) ?? 0;
  return precision === 0 ? '' : '.' + fraction.slice(1, precision + 1).padEnd(precision, '0');
}

function roundDecimal(value: string, scale: number): string {
  const parts = /^([+-]?)(\d*)(?:\.(\d*))?$/.exec(value);
  if (parts === null || parts[2] + (parts[3] ?? '') === '') return value;
  const fraction = (parts[3] ?? '').padEnd(scale + 1, '0');
  let digits = BigInt(parts[2] + fraction.slice(0, scale));
  if (fraction[scale]! >= '5') digits++;
  const text = digits.toString().padStart(scale + 1, '0');
  const number = scale === 0 ? text : `${text.slice(0, -scale)}.${text.slice(-scale)}`;
  return parts[1] === '-' && digits !== 0n ? `-${number}` : number;
}

function columnLength(columnType: string, typeName: string): number | null {
  return typeName === 'enum' || typeName === 'set' ? null : mysqlColumnLength(columnType);
}

export function mysqlDataTypeName(typeExpression: string): string {
  return /^\s*([a-z]+\d?)/i.exec(typeExpression)?.[1]?.toLowerCase() ?? typeExpression.toLowerCase();
}

export function mysqlColumnLength(typeExpression: string): number | null {
  const match = /\(\s*(\d+)/.exec(typeExpression);
  return match === null ? null : Number(match[1]);
}

export function mysqlColumnScale(typeExpression: string): number | null {
  const match = /\(\s*\d+\s*,\s*(\d+)\s*\)/.exec(typeExpression);
  return match === null ? null : Number(match[1]);
}

export function isUnsignedColumn(typeExpression: string): boolean {
  return /\b(?:unsigned|zerofill)\b/i.test(typeExpression.replace(/\(.*\)/s, ''));
}

export function parseEnumValues(columnType: string): readonly string[] | null {
  const match = /^(?:enum|set)\s*\((.*)\)/is.exec(columnType.trim());
  if (match === null) return null;
  const values: string[] = [];
  // INFORMATION_SCHEMA doubles single quotes and leaves every other character as it is.
  for (const [, value] of match[1]!.matchAll(/'((?:[^']|'')*)'\s*(?:,|$)/g)) values.push(value!.replaceAll("''", "'"));
  return values.length === 0 ? null : Object.freeze(values);
}

export function mysqlJdbcType(typeName: string): number {
  switch (typeName.toLowerCase()) {
    case 'bit': return -7;
    case 'tinyint': return -6;
    case 'smallint': return 5;
    case 'mediumint':
    case 'int':
    case 'integer':
    case 'year': return 4;
    case 'bigint': return -5;
    case 'float': return 6;
    case 'double':
    case 'real': return 8;
    case 'decimal':
    case 'numeric': return 3;
    case 'date': return 91;
    case 'time': return 92;
    case 'datetime':
    case 'timestamp': return 93;
    case 'char':
    case 'enum':
    case 'set': return 1;
    case 'binary': return -2;
    case 'varbinary': return -3;
    case 'tinyblob':
    case 'blob':
    case 'mediumblob':
    case 'longblob': return 2004;
    case 'tinytext':
    case 'text':
    case 'mediumtext':
    case 'longtext': return -1;
    case 'json':
    case 'vector':
    case 'geometry':
    case 'point':
    case 'linestring':
    case 'polygon':
    case 'multipoint':
    case 'multilinestring':
    case 'multipolygon':
    case 'geomcollection':
    case 'geometrycollection': return 1111;
    default: return 12;
  }
}

/** The type codes that may stand for a column type in a TABLE_MAP event. */
const BINLOG_TYPE_CODES: Readonly<Record<string, readonly number[]>> = {
  decimal: [0, 246], tinyint: [1], smallint: [2], mediumint: [9], int: [3], bigint: [8], float: [4], double: [5],
  timestamp: [7, 17], date: [10, 14], time: [11, 19], datetime: [12, 18], year: [13], bit: [16], json: [245],
  enum: [247, 254], set: [248, 254], char: [254, 15, 253], binary: [254, 15], varchar: [15, 253, 141], varbinary: [15, 253, 141],
  tinyblob: [249, 252], blob: [252, 140], mediumblob: [250, 252], longblob: [251, 252],
  tinytext: [249, 252], text: [252, 140], mediumtext: [250, 252, 140], longtext: [251, 252, 140],
};

/** Reports whether a stored column type can have produced the type code of a binlog event. */
export function matchesBinlogType(typeName: string, typeCode: number): boolean {
  return BINLOG_TYPE_CODES[typeName]?.includes(typeCode) ?? true;
}

export function mysqlNativeType(typeName: string): number {
  const native: Readonly<Record<string, number>> = {
    timestamp: 17, date: 10, time: 19, datetime: 18, decimal: 246, char: 254, binary: 254, enum: 247, set: 248,
    integer: 3, int24: 9, real: 5, tinyblob: 249, tinytext: 249, mediumblob: 250, mediumtext: 250, longblob: 251, longtext: 251,
    geometry: 255, point: 255, linestring: 255, polygon: 255, multipoint: 255, multilinestring: 255, multipolygon: 255,
    geometrycollection: 255, geomcollection: 255, vector: 242,
  };
  return native[typeName] ?? BINLOG_TYPE_CODES[typeName]?.[0] ?? -1;
}
