import { optionalDependency } from '../core/optional-dependency.js';
import type { Pgoutput } from 'pg-logical-replication';

import { SourceError } from '../core/errors.js';
import type { NormalizedPostgresConnectorOptions } from './config.js';
import {
  markUnchangedToastColumns,
  parseDecoderbufsMoneyValue,
  parseDecoderbufsTemporalValue,
  parsePostgresTextValue,
  representPostgresBinaryValue,
  type PostgresTypeMappings,
} from './pgoutput.js';

const optionalPgLogicalReplication = optionalDependency<typeof import('pg-logical-replication')>('pg-logical-replication');
const optionalPg = optionalDependency<typeof import('pg')>('pg');

export type DecoderbufsRelationLoader = (
  schema: string,
  table: string,
  refresh?: boolean,
) => Promise<Pgoutput.MessageRelation | null>;

export async function decodeDecoderbufsMessage(
  source: unknown,
  frameLsn: string,
  loadRelation: DecoderbufsRelationLoader,
  options: NormalizedPostgresConnectorOptions,
  mappings: PostgresTypeMappings,
): Promise<Pgoutput.Message | null> {
  const message = asRecord(source, 'PostgreSQL decoderbufs message');
  const operation = readField(message, 'op');
  const operationNumber = typeof operation.value === 'string'
    ? operation.value.toUpperCase()
    : Number(operation.value);
  const xid = asUnsignedInt32(readField(message, 'transactionId', 'transaction_id').value);
  const commitTime = toBigInt(readField(message, 'commitTime', 'commit_time').value ?? 0, 'commit time');

  if (operationNumber === optionalPgLogicalReplication.ProtocolBuffersOperation.BEGIN || operationNumber === 'BEGIN') {
    return { tag: 'begin', commitLsn: null, commitTime, xid };
  }
  if (operationNumber === optionalPgLogicalReplication.ProtocolBuffersOperation.COMMIT || operationNumber === 'COMMIT') {
    return { tag: 'commit', flags: 0, commitLsn: frameLsn, commitEndLsn: frameLsn, commitTime };
  }
  if (operationNumber !== optionalPgLogicalReplication.ProtocolBuffersOperation.INSERT &&
    operationNumber !== optionalPgLogicalReplication.ProtocolBuffersOperation.UPDATE &&
    operationNumber !== optionalPgLogicalReplication.ProtocolBuffersOperation.DELETE &&
    operationNumber !== 'INSERT' && operationNumber !== 'UPDATE' && operationNumber !== 'DELETE') {
    return null;
  }

  const tableValue = readField(message, 'table').value;
  if (typeof tableValue !== 'string' || tableValue.length === 0) {
    throw new SourceError('PostgreSQL decoderbufs row message does not include a table name');
  }
  const [schema, table] = parseQualifiedIdentifier(tableValue);
  const newTuple = readArray(message, 'newTuple', 'new_tuple');
  const oldTuple = readArray(message, 'oldTuple', 'old_tuple');
  const typeInfoField = readArrayField(message, 'newTypeinfo', 'new_typeinfo');
  if (operationNumber !== optionalPgLogicalReplication.ProtocolBuffersOperation.DELETE && operationNumber !== 'DELETE') {
    if (newTuple.length > 0 && (!typeInfoField.present || typeInfoField.values.length !== newTuple.length)) {
      throw new SourceError(
        'PostgreSQL decoderbufs row message does not contain matching column type metadata; upgrade the database output plugin',
      );
    }
  }

  let relation = await loadRelation(schema, table);
  if (relation === null) return null;
  const allDatums = [...newTuple, ...oldTuple];
  const findIncompatibleDatum = (metadata: Pgoutput.MessageRelation): unknown | undefined => allDatums.find((datum) => {
    const name = datumName(datum);
    const column = metadata.columns.find((candidate) => candidate.name === name);
    const typeOid = datumTypeOid(datum);
    return column === undefined || (typeOid !== null && typeOid !== column.typeOid);
  });
  if (findIncompatibleDatum(relation) !== undefined) {
    relation = await loadRelation(schema, table, true);
    if (relation === null) return null;
  }
  const incompatibleDatum = findIncompatibleDatum(relation);
  if (incompatibleDatum !== undefined) {
    throw new SourceError(
      `PostgreSQL decoderbufs column ${datumName(incompatibleDatum)} does not match table metadata for ${schema}.${table}`,
    );
  }

  const newRow = tupleValue(newTuple, typeInfoField.values, relation, options, mappings);
  const oldRow = tupleValue(oldTuple, [], relation, options, mappings);
  if (newRow.row !== null && oldRow.row !== null && newRow.unchanged.length > 0) {
    // The old row, when PostgreSQL sends one, still has the values that did not change.
    const missing: string[] = [];
    for (const name of newRow.unchanged) {
      const previous = oldRow.row[name];
      if (previous === undefined || previous === null || oldRow.unchanged.includes(name)) missing.push(name);
      else newRow.row[name] = previous;
    }
    markUnchangedToastColumns(newRow.row, missing);
  }
  switch (operationNumber) {
    case optionalPgLogicalReplication.ProtocolBuffersOperation.INSERT:
    case 'INSERT':
      return { tag: 'insert', relation, new: newRow.row ?? Object.create(null) as Record<string, unknown> };
    case optionalPgLogicalReplication.ProtocolBuffersOperation.UPDATE:
    case 'UPDATE':
      return {
        tag: 'update',
        relation,
        key: null,
        old: oldRow.row,
        new: newRow.row ?? Object.create(null) as Record<string, unknown>,
      };
    case optionalPgLogicalReplication.ProtocolBuffersOperation.DELETE:
    case 'DELETE':
      return { tag: 'delete', relation, key: null, old: oldRow.row };
    default:
      return null;
  }
}

function tupleValue(
  source: readonly unknown[],
  typeInfo: readonly unknown[],
  relation: Pgoutput.MessageRelation,
  options: NormalizedPostgresConnectorOptions,
  mappings: PostgresTypeMappings,
): { row: Record<string, unknown> | null; unchanged: string[] } {
  const row = Object.create(null) as Record<string, unknown>;
  const unchanged: string[] = [];
  const placeholder = options.unavailableValuePlaceholder.startsWith('hex:')
    ? Buffer.from(options.unavailableValuePlaceholder.slice(4), 'hex')
    : options.unavailableValuePlaceholder;
  for (let index = 0; index < source.length; index++) {
    const datum = asRecord(source[index], 'PostgreSQL decoderbufs datum');
    const name = datumName(datum);
    const column = relation.columns.find((candidate) => candidate.name === name);
    if (column === undefined) throw new SourceError(`PostgreSQL decoderbufs column ${name} has no relation metadata`);
    const typeInformation = asOptionalRecord(typeInfo[index]);
    const modifier = typeInformation === null ? undefined : readField(typeInformation, 'modifier').value;
    const typeMod = column.typeMod >= 0 || typeof modifier !== 'string'
      ? column.typeMod
      : parseTypeModifier(modifier, column.typeOid);
    const value = fieldValue(datum);
    if (value.unchanged) {
      row[name] = placeholder;
      unchanged.push(name);
      continue;
    }
    row[name] = convertDatumValue(value.kind, value.value, column.typeOid, typeMod, options, mappings);
  }
  markUnchangedToastColumns(row, unchanged);
  return { row: source.length === 0 ? null : row, unchanged };
}

function convertDatumValue(
  kind: DatumKind | null,
  value: unknown,
  typeOid: number,
  typeMod: number,
  options: NormalizedPostgresConnectorOptions,
  mappings: PostgresTypeMappings,
): unknown {
  if (kind === null) return null;
  const [baseTypeOid, effectiveTypeMod] = resolveBaseType(typeOid, typeMod, mappings);
  if (kind === 'int32' || kind === 'int64' || kind === 'double') {
    if ([1082, 1083, 1114, 1184, 1266].includes(baseTypeOid)) {
      return parseDecoderbufsTemporalValue(baseTypeOid, effectiveTypeMod, kind === 'int32'
        ? asInteger(value, 'integer datum')
        : kind === 'double'
          ? asFiniteNumber(value, 'double datum')
          : toBigInt(value, 'int64 datum'));
    }
  }

  switch (kind) {
    case 'int32':
      return asInteger(value, 'integer datum');
    case 'int64': {
      const integer = toBigInt(value, 'int64 datum');
      if (baseTypeOid === 790) {
        return parseDecoderbufsMoneyValue(
          integer,
          mappings,
          options.decimalHandlingMode,
          options.moneyFractionDigits,
        );
      }
      return integer;
    }
    case 'float':
    case 'double': {
      const number = asFiniteNumber(value, 'floating point datum');
      if (baseTypeOid === 1700) {
        return parsePostgresTextValue(
          typeOid,
          typeMod,
          String(number),
          optionalPg.types.getTypeParser(typeOid, 'text'),
          mappings,
          options.hstoreHandlingMode,
          options.binaryHandlingMode,
          options.intervalHandlingMode,
          options.decimalHandlingMode,
          options.moneyFractionDigits,
        );
      }
      return Number.isFinite(number) ? number : String(number);
    }
    case 'bool':
      return Boolean(value);
    case 'string':
      return parsePostgresTextValue(
        typeOid,
        typeMod,
        String(value),
        optionalPg.types.getTypeParser(typeOid, 'text'),
        mappings,
        options.hstoreHandlingMode,
        options.binaryHandlingMode,
        options.intervalHandlingMode,
        options.decimalHandlingMode,
        options.moneyFractionDigits,
      );
    case 'bytes': {
      const bytes = asBytes(value);
      if (baseTypeOid === 17) {
        return representPostgresBinaryValue(typeOid, bytes, mappings, options.binaryHandlingMode);
      }
      return parsePostgresTextValue(
        typeOid,
        typeMod,
        bytes.toString('utf8'),
        optionalPg.types.getTypeParser(typeOid, 'text'),
        mappings,
        options.hstoreHandlingMode,
        options.binaryHandlingMode,
        options.intervalHandlingMode,
        options.decimalHandlingMode,
        options.moneyFractionDigits,
      );
    }
    case 'point': {
      const point = asRecord(value, 'PostgreSQL decoderbufs point');
      return {
        x: asFiniteNumber(readField(point, 'x').value, 'point x coordinate'),
        y: asFiniteNumber(readField(point, 'y').value, 'point y coordinate'),
      };
    }
    default:
      return undefined;
  }
}

type DatumKind = 'int32' | 'int64' | 'float' | 'double' | 'bool' | 'string' | 'bytes' | 'point';

function fieldValue(datum: Record<string, unknown>): { kind: DatumKind | null; value: unknown; unchanged: boolean } {
  const missing = readField(datum, 'datumMissing', 'datum_missing');
  if (missing.present && missing.value === true) return { kind: null, value: null, unchanged: true };
  const variants: readonly [DatumKind, readonly string[]][] = [
    ['int32', ['datumInt32', 'datum_int32']],
    ['int64', ['datumInt64', 'datum_int64']],
    ['float', ['datumFloat', 'datum_float']],
    ['double', ['datumDouble', 'datum_double']],
    ['bool', ['datumBool', 'datum_bool']],
    ['string', ['datumString', 'datum_string']],
    ['bytes', ['datumBytes', 'datum_bytes']],
    ['point', ['datumPoint', 'datum_point']],
  ];
  for (const [kind, names] of variants) {
    const field = readField(datum, ...names);
    if (field.present) return { kind, value: field.value, unchanged: false };
  }
  return { kind: null, value: null, unchanged: false };
}

function datumName(datum: unknown): string {
  const record = asRecord(datum, 'PostgreSQL decoderbufs datum');
  const name = readField(record, 'columnName', 'column_name').value;
  if (typeof name !== 'string' || name.length === 0) {
    throw new SourceError('PostgreSQL decoderbufs datum does not include a column name');
  }
  return unquoteIdentifierPart(name);
}

function datumTypeOid(datum: unknown): number | null {
  const record = asRecord(datum, 'PostgreSQL decoderbufs datum');
  const field = readField(record, 'columnType', 'column_type');
  if (!field.present) return null;
  return asInteger(field.value, 'column type OID');
}

function parseTypeModifier(modifier: string, typeOid: number): number {
  const match = /\((\d+)(?:\s*,\s*(-?\d+))?\)/.exec(modifier);
  if (match === null || match[1] === undefined) return -1;
  const first = Number(match[1]);
  const second = match[2] === undefined ? undefined : Number(match[2]);
  if (typeOid === 1700 && second !== undefined && Number.isInteger(first) && Number.isInteger(second)) {
    return ((first << 16) | (second & 0xffff)) + 4;
  }
  if ([1042, 1043, 1560, 1562].includes(typeOid)) return first + 4;
  if ([1083, 1114, 1184, 1266].includes(typeOid) && first <= 6) return first + 4;
  return -1;
}

function parseQualifiedIdentifier(value: string): [string, string] {
  const parts: string[] = [];
  let position = 0;
  while (position < value.length) {
    while (/\s/.test(value[position] ?? '')) position++;
    let part = '';
    if (value[position] === '"') {
      position++;
      let closed = false;
      while (position < value.length) {
        const character = value[position]!;
        if (character === '"') {
          if (value[position + 1] === '"') {
            part += '"';
            position += 2;
          } else {
            position++;
            closed = true;
            break;
          }
        } else {
          part += character;
          position++;
        }
      }
      if (!closed) throw new SourceError(`Invalid quoted PostgreSQL table identifier ${value}`);
    } else {
      const start = position;
      while (position < value.length && value[position] !== '.') position++;
      part = value.slice(start, position).trim();
    }
    if (part.length === 0) throw new SourceError(`Invalid PostgreSQL table identifier ${value}`);
    parts.push(part);
    while (/\s/.test(value[position] ?? '')) position++;
    if (position === value.length) break;
    if (value[position] !== '.' || parts.length >= 2) {
      throw new SourceError(`Invalid PostgreSQL table identifier ${value}`);
    }
    position++;
  }
  if (parts.length !== 2 || parts[0] === undefined || parts[1] === undefined) {
    throw new SourceError(`PostgreSQL decoderbufs table name must be schema-qualified: ${value}`);
  }
  return [parts[0], parts[1]];
}

function unquoteIdentifierPart(value: string): string {
  return value.startsWith('"') && value.endsWith('"')
    ? value.slice(1, -1).replaceAll('""', '"')
    : value;
}

function resolveBaseType(
  typeOid: number,
  typeMod: number,
  mappings: PostgresTypeMappings,
): [number, number] {
  let type = typeOid;
  let modifier = typeMod;
  const seen = new Set<number>();
  while (!seen.has(type)) {
    seen.add(type);
    const baseType = mappings.domainBaseTypeOids.get(type);
    if (baseType === undefined) break;
    const domainModifier = mappings.domainTypeModifiers.get(type);
    if (domainModifier !== undefined && domainModifier >= 0) modifier = domainModifier;
    type = baseType;
  }
  return [type, modifier];
}

function readArray(record: Record<string, unknown>, ...names: string[]): unknown[] {
  const field = readArrayField(record, ...names);
  return field.values;
}

function readArrayField(
  record: Record<string, unknown>,
  ...names: string[]
): { present: boolean; values: unknown[] } {
  const field = readField(record, ...names);
  if (!field.present || field.value === undefined || field.value === null) {
    return { present: false, values: [] };
  }
  if (!Array.isArray(field.value)) throw new SourceError(`Invalid PostgreSQL decoderbufs ${names[0]} field`);
  return { present: true, values: field.value };
}

function readField(
  record: Record<string, unknown>,
  ...names: string[]
): { present: boolean; value: unknown } {
  for (const name of names) {
    if (Object.hasOwn(record, name)) return { present: true, value: record[name] };
  }
  return { present: false, value: undefined };
}

function asRecord(value: unknown, label: string): Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new SourceError(`${label} is invalid`);
  }
  return value as Record<string, unknown>;
}

function asOptionalRecord(value: unknown): Record<string, unknown> | null {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
    ? value as Record<string, unknown>
    : null;
}

function asUnsignedInt32(value: unknown): number {
  const integer = Number(value);
  if (!Number.isInteger(integer)) throw new SourceError('PostgreSQL decoderbufs transaction id is invalid');
  return integer >>> 0;
}

function asInteger(value: unknown, label: string): number {
  const integer = Number(value);
  if (!Number.isSafeInteger(integer)) throw new SourceError(`PostgreSQL decoderbufs ${label} is invalid`);
  return integer;
}

function asFiniteNumber(value: unknown, label: string): number {
  const number = Number(value);
  if (Number.isNaN(number)) throw new SourceError(`PostgreSQL decoderbufs ${label} is invalid`);
  return number;
}

function toBigInt(value: unknown, label: string): bigint {
  if (typeof value === 'bigint') return value;
  if (typeof value === 'number') {
    if (!Number.isSafeInteger(value)) throw new SourceError(`PostgreSQL decoderbufs ${label} is not an exact integer`);
    return BigInt(value);
  }
  if (typeof value === 'string' && /^-?\d+$/.test(value)) return BigInt(value);
  if (typeof value === 'object' && value !== null && 'toString' in value) {
    const text = String(value);
    if (/^-?\d+$/.test(text)) return BigInt(text);
  }
  throw new SourceError(`PostgreSQL decoderbufs ${label} is invalid`);
}

function asBytes(value: unknown): Buffer {
  if (Buffer.isBuffer(value)) return value;
  if (value instanceof Uint8Array) return Buffer.from(value);
  if (typeof value === 'string') return Buffer.from(value, 'base64');
  throw new SourceError('PostgreSQL decoderbufs byte datum is invalid');
}
