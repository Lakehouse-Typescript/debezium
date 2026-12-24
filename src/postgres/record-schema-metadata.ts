import type {
  ChangeRecordColumnMetadata,
  ChangeRecordLogicalType,
  ChangeRecordSchemaMetadata,
} from '../core/types.js';
import type { ChangeRecord } from '../core/types.js';
import type { PostgresColumnMatcher } from './column-filter.js';
import type { PostgresTypeMappings } from './pgoutput.js';
import type { DataCollectionId } from '../relational/topic-naming-strategy.js';

const metadataByRecord = new WeakMap<object, ChangeRecordSchemaMetadata>();
const collectionByRecord = new WeakMap<object, DataCollectionId>();
const snapshotMarkerByRecord = new WeakMap<object, PostgresSnapshotMarker>();

/** Position of a row within a snapshot, as Debezium reports it in `source.snapshot`. */
export type PostgresSnapshotMarker =
  | 'first'
  | 'first_in_data_collection'
  | 'true'
  | 'last_in_data_collection'
  | 'last';

/** Catalog facts that neither pgoutput nor a query result carries. */
export interface PostgresColumnDetails {
  readonly nativeType: number;
  readonly nativeTypeModifier: number;
  readonly optional: boolean;
  readonly hasDefaultValue: boolean;
  readonly defaultValue?: unknown;
}

export interface PostgresColumnDefinition {
  readonly name: string;
  readonly nativeType: number;
  readonly nativeTypeModifier: number;
  readonly typeName?: string;
  readonly typeExpression?: string;
  readonly jdbcType?: number;
  readonly length?: number | null;
  readonly scale?: number | null;
  readonly optional?: boolean;
  readonly hasDefaultValue?: boolean;
  readonly defaultValue?: unknown;
  readonly charsetName?: string | null;
  readonly comment?: string | null;
  readonly logicalType?: ChangeRecordLogicalType;
  readonly arrayElementType?: number;
  readonly baseType?: number;
  readonly baseTypeModifier?: number;
  readonly enumValues?: readonly string[];
}

/** Follows a chain of domains to the type that stores the value. */
export function resolvePostgresDomain(
  nativeType: number,
  nativeTypeModifier: number,
  mappings: PostgresTypeMappings,
): { readonly type: number; readonly modifier: number } {
  let type = nativeType;
  let modifier = nativeTypeModifier;
  const seen = new Set<number>();
  while (!seen.has(type)) {
    seen.add(type);
    const baseType = mappings.domainBaseTypeOids.get(type);
    if (baseType === undefined) break;
    const domainModifier = mappings.domainTypeModifiers.get(type);
    if (domainModifier !== undefined && domainModifier >= 0) modifier = domainModifier;
    type = baseType;
  }
  return { type, modifier };
}

export function postgresLogicalTypeMetadata(
  nativeType: number,
  nativeTypeModifier: number,
  mappings: PostgresTypeMappings,
): Pick<
  ChangeRecordColumnMetadata,
  'logicalType' | 'arrayElementType' | 'baseType' | 'baseTypeModifier' | 'enumValues'
> {
  const column = resolvePostgresDomain(nativeType, nativeTypeModifier, mappings);
  const declaredElementType = mappings.arrayElementTypeOids.get(column.type);
  const element = declaredElementType === undefined
    ? undefined
    : resolvePostgresDomain(declaredElementType, column.modifier, mappings);
  const valueType = element?.type ?? column.type;
  const modifier = element?.modifier ?? column.modifier;
  const logicalType = postgresLogicalType(valueType, mappings);
  const enumValues = mappings.enumLabels?.get(valueType);
  return {
    ...(logicalType === undefined ? {} : { logicalType }),
    ...(element === undefined ? {} : { arrayElementType: element.type }),
    ...(column.type === nativeType && modifier === nativeTypeModifier
      ? {}
      : { baseType: column.type, baseTypeModifier: modifier }),
    ...(enumValues === undefined ? {} : { enumValues }),
  };
}

function postgresLogicalType(type: number, mappings: PostgresTypeMappings): ChangeRecordLogicalType | undefined {
  if (mappings.enumTypeOids?.has(type) === true) return 'enum';
  if (mappings.hstoreTypeOids.has(type)) return 'hstore';
  if (mappings.ltreeTypeOids.has(type)) return 'ltree';
  return mappings.postgisTypeOids.get(type) ?? mappings.pgVectorTypeOids.get(type);
}

/** Catalog description of one table, shared by all of its records. */
export interface PostgresTableDescription {
  readonly columns: ReadonlyMap<string, PostgresColumnDetails>;
  readonly typeMappings: PostgresTypeMappings;
}

/** Builds the metadata shared by every record of a table. Build it once per table version, not per record. */
export function describePostgresColumns(
  columns: readonly { readonly name: string; readonly type: number; readonly modifier: number }[],
  description: PostgresTableDescription,
): PostgresColumnDefinition[] {
  return columns.map((column) => {
    const details = description.columns.get(column.name);
    return {
      name: column.name,
      nativeType: column.type,
      nativeTypeModifier: column.modifier,
      ...postgresLogicalTypeMetadata(column.type, column.modifier, description.typeMappings),
      ...(details === undefined ? {} : {
        optional: details.optional,
        hasDefaultValue: details.hasDefaultValue,
        ...(details.hasDefaultValue ? { defaultValue: details.defaultValue } : {}),
      }),
    };
  });
}

export function setPostgresSnapshotMarker(record: ChangeRecord, marker: PostgresSnapshotMarker): void {
  snapshotMarkerByRecord.set(record, marker);
}

export function getPostgresSnapshotMarker(record: ChangeRecord): PostgresSnapshotMarker | undefined {
  return snapshotMarkerByRecord.get(record);
}

export function attachChangeRecordSchemaMetadata<T extends object>(
  record: T,
  schemaMetadata: ChangeRecordSchemaMetadata,
  collection?: DataCollectionId,
): T {
  metadataByRecord.set(record, schemaMetadata);
  if (collection !== undefined) collectionByRecord.set(record, collection);
  return record;
}

export function getChangeRecordSchemaMetadata(
  record: ChangeRecord,
): ChangeRecordSchemaMetadata | undefined {
  return metadataByRecord.get(record);
}

export function getChangeRecordDataCollectionId(record: ChangeRecord): DataCollectionId | undefined {
  return collectionByRecord.get(record);
}

export function createPostgresRecordSchemaMetadata(
  columns: readonly PostgresColumnDefinition[],
  keyColumnNames: readonly string[],
  schemaName: string,
  tableName: string,
  columnMatcher: PostgresColumnMatcher,
  typeMappings?: PostgresTypeMappings,
): ChangeRecordSchemaMetadata {
  const byName = new Map<string, ChangeRecordColumnMetadata>();
  const fields = columns.map((column) => {
    const typeName = column.typeName ?? typeMappings?.typeNames?.get(column.nativeType) ?? postgresTypeName(column.nativeType);
    const dimensions = postgresTypeDimensions(typeName, column.nativeTypeModifier);
    const metadata = Object.freeze({
      name: column.name,
      nativeType: column.nativeType,
      nativeTypeModifier: column.nativeTypeModifier,
      jdbcType: column.jdbcType ?? postgresJdbcType(typeName, column.nativeType),
      typeName,
      typeExpression: column.typeExpression ?? dimensions.typeExpression,
      length: column.length ?? dimensions.length,
      scale: column.scale ?? dimensions.scale,
      optional: column.optional ?? true,
      hasDefaultValue: column.hasDefaultValue ?? false,
      defaultValue: column.defaultValue,
      charsetName: column.charsetName ?? null,
      comment: column.comment ?? null,
      ...(column.logicalType === undefined ? {} : { logicalType: column.logicalType }),
      ...(column.arrayElementType === undefined ? {} : { arrayElementType: column.arrayElementType }),
      ...(column.baseType === undefined ? {} : { baseType: column.baseType }),
      ...(column.baseTypeModifier === undefined ? {} : { baseTypeModifier: column.baseTypeModifier }),
      ...(column.enumValues === undefined ? {} : { enumValues: column.enumValues }),
    });
    byName.set(column.name, metadata);
    return metadata;
  });
  const keyFields = keyColumnNames.flatMap((name) => {
    const metadata = byName.get(name);
    return metadata === undefined ? [] : [metadata];
  });
  const valueFields = columnMatcher.isFiltering
    ? fields.filter((field) => columnMatcher.matches(schemaName, tableName, field.name))
    : fields;

  return Object.freeze({
    keyFields: Object.freeze(keyFields),
    valueFields: Object.freeze(valueFields),
  });
}

function postgresTypeName(oid: number): string {
  switch (oid) {
    case 16: return 'bool';
    case 17: return 'bytea';
    case 18: return 'char';
    case 19: return 'name';
    case 20: return 'int8';
    case 21: return 'int2';
    case 23: return 'int4';
    case 25: return 'text';
    case 26: return 'oid';
    case 114: return 'json';
    case 600: return 'point';
    case 601: return 'lseg';
    case 602: return 'path';
    case 603: return 'box';
    case 604: return 'polygon';
    case 628: return 'line';
    case 650: return 'cidr';
    case 700: return 'float4';
    case 701: return 'float8';
    case 718: return 'circle';
    case 790: return 'money';
    case 829: return 'macaddr';
    case 869: return 'inet';
    case 1042: return 'bpchar';
    case 1043: return 'varchar';
    case 1082: return 'date';
    case 1083: return 'time';
    case 1114: return 'timestamp';
    case 1184: return 'timestamptz';
    case 1186: return 'interval';
    case 1266: return 'timetz';
    case 1560: return 'bit';
    case 1562: return 'varbit';
    case 1700: return 'numeric';
    case 2950: return 'uuid';
    case 3802: return 'jsonb';
    default: return `oid_${oid}`;
  }
}

function postgresJdbcType(typeName: string, oid: number): number {
  if (typeName.startsWith('_') || [1000, 1001, 1002, 1003, 1005, 1007, 1009, 1016, 1021, 1022, 1231].includes(oid)) {
    return 2003;
  }
  switch (typeName) {
    case 'bool': return 16;
    case 'bytea': return -2;
    case 'int2': return 5;
    case 'int4':
    case 'oid': return 4;
    case 'int8': return -5;
    case 'float4': return 7;
    case 'float8': return 8;
    case 'numeric':
    case 'money': return 2;
    case 'bpchar': return 1;
    case 'varchar':
    case 'text':
    case 'name':
    case 'char': return 12;
    case 'date': return 91;
    case 'time': return 92;
    case 'timestamp': return 93;
    case 'timestamptz': return 2014;
    default: return 1111;
  }
}

function postgresTypeDimensions(
  typeName: string,
  typeModifier: number,
): { readonly typeExpression: string; readonly length: number | null; readonly scale: number | null } {
  if (typeModifier < 0) return { typeExpression: typeName, length: null, scale: null };
  if (typeName === 'numeric') {
    const encoded = typeModifier - 4;
    const precision = (encoded >>> 16) & 0xffff;
    const rawScale = encoded & 0x7ff;
    const scale = (rawScale & 0x400) === 0 ? rawScale : rawScale - 0x800;
    return {
      typeExpression: precision === 0 ? typeName : `${typeName}(${precision},${scale})`,
      length: precision === 0 ? null : precision,
      scale,
    };
  }
  if (typeName === 'varchar' || typeName === 'bpchar' || typeName === 'bit' || typeName === 'varbit') {
    const length = typeName === 'bit' || typeName === 'varbit' ? typeModifier : typeModifier - 4;
    return {
      typeExpression: length >= 0 ? `${typeName}(${length})` : typeName,
      length: length >= 0 ? length : null,
      scale: null,
    };
  }
  if (['time', 'timetz', 'timestamp', 'timestamptz'].includes(typeName)) {
    return { typeExpression: `${typeName}(${typeModifier})`, length: null, scale: null };
  }
  return { typeExpression: typeName, length: null, scale: null };
}
