import { Buffer } from 'node:buffer';
import { isDeepStrictEqual } from 'node:util';
import { ConnectDataError, Schema, Struct, type SchemaFieldDefinition } from '../connect/data.js';
import { Envelope, type OperationCode } from '../connect/envelope.js';
import { SourceRecord, type RecordHeader } from '../connect/record.js';
import { SchemaChangeRecordBuilder, type SchemaChangeColumn, type SchemaChangeTable } from '../connect/schema-change.js';
import type { SourceOffset, SourcePartition } from '../connect/connector.js';
import { DEBEZIUM_VERSION } from '../core/version.js';
import type { NormalizedSqliteConnectorOptions } from './config.js';
import { augmentSourceRecordKey, dataCollectionId } from '../relational/topic-naming-strategy.js';

export interface SqliteColumn {
  readonly name: string;
  readonly declaredType: string;
  readonly notNull: boolean;
  readonly defaultExpression: string | null;
  readonly primaryKeyOrder: number;
  readonly hidden: number;
}

export interface SqliteTable {
  readonly name: string;
  readonly columns: readonly SqliteColumn[];
  readonly primaryKeyColumnNames: readonly string[];
  readonly signature: string;
}

export type SqliteSnapshotMarker = 'true' | 'last';

class SqliteNumericPrecisionError extends ConnectDataError {}

const SQLITE_SOURCE_SCHEMA = Schema.struct([
  { name: 'version', schema: Schema.STRING_SCHEMA },
  { name: 'connector', schema: Schema.STRING_SCHEMA },
  { name: 'name', schema: Schema.STRING_SCHEMA },
  { name: 'ts_ms', schema: Schema.INT64_SCHEMA },
  { name: 'snapshot', schema: Schema.STRING_SCHEMA },
  { name: 'db', schema: Schema.STRING_SCHEMA },
  { name: 'table', schema: Schema.STRING_SCHEMA },
  { name: 'change_id', schema: Schema.INT64_SCHEMA },
], { name: 'io.debezium.connector.sqlite.Source', version: 1 });

export class SqliteRecordBuilder {
  private readonly schemaChangeBuilder = new SchemaChangeRecordBuilder('sqlite', SQLITE_SOURCE_SCHEMA);
  private readonly tableSchemas = new Map<string, TableRecordSchemas>();

  constructor(
    private readonly options: NormalizedSqliteConnectorOptions,
    private readonly partition: SourcePartition,
  ) {}

  schemaChange(
    table: SqliteTable,
    type: 'CREATE' | 'ALTER',
    changeId: bigint,
    snapshot: SqliteSnapshotMarker | 'false',
    timestamp: number,
    sourceOffset: SourceOffset,
  ): SourceRecord {
    return this.schemaChangeBuilder.create({
      topicPrefix: this.options.topicNamingStrategy.schemaChangeTopic(),
      sourcePartition: this.partition,
      sourceOffset,
      source: sourceStruct(this.options.topicPrefix, table.name, changeId, snapshot, timestamp),
      databaseName: this.options.topicPrefix,
      schemaName: null,
      ddl: null,
      tableChanges: [{
        type,
        database: 'sqlite',
        name: table.name,
        id: table.name,
        table: schemaChangeTable(table),
      }],
      timestamp,
    });
  }

  dropSchemaChange(
    tableName: string,
    changeId: bigint,
    timestamp: number,
    sourceOffset: SourceOffset,
  ): SourceRecord {
    return this.schemaChangeBuilder.create({
      topicPrefix: this.options.topicNamingStrategy.schemaChangeTopic(),
      sourcePartition: this.partition,
      sourceOffset,
      source: sourceStruct(this.options.topicPrefix, tableName, changeId, 'false', timestamp),
      databaseName: this.options.topicPrefix,
      schemaName: null,
      ddl: null,
      tableChanges: [{
        type: 'DROP',
        database: 'sqlite',
        name: tableName,
        id: tableName,
        table: null,
      }],
      timestamp,
    });
  }

  change(
    table: SqliteTable,
    operation: Extract<OperationCode, 'r' | 'c' | 'u' | 'd'>,
    oldRow: Readonly<Record<string, unknown>> | null,
    newRow: Readonly<Record<string, unknown>> | null,
    changeId: bigint,
    snapshot: SqliteSnapshotMarker | 'false',
    timestamp: number,
    sourceOffset: SourceOffset,
  ): readonly SourceRecord[] | null {
    const schemas = this.schemasFor(table);
    const before = oldRow === null ? null : convertRow(schemas.rowSchema, schemas.rowColumns, oldRow, this.options);
    const after = newRow === null ? null : convertRow(schemas.rowSchema, schemas.rowColumns, newRow, this.options);
    if ((oldRow !== null && before === null) || (newRow !== null && after === null)) return null;
    const keyData = newRow ?? oldRow;
    const key = schemas.keySchema === null || keyData === null
      ? null
      : convertRow(schemas.keySchema, schemas.keyColumns, keyData, this.options);
    if (schemas.keySchema !== null && key === null) return null;
    const source = sourceStruct(this.options.topicPrefix, table.name, changeId, snapshot, timestamp);
    const context: ChangeContext = { schemas, table, timestamp, sourceOffset };
    switch (operation) {
      case 'r': return [this.record(context, key, schemas.envelope.read(after, source, timestamp))];
      case 'c': return [this.record(context, key, schemas.envelope.create(after, source, timestamp))];
      case 'd': return this.deleted(context, key, schemas.envelope.delete(before, source, timestamp));
      case 'u': {
        const oldKey = schemas.keySchema === null || oldRow === null
          ? null
          : convertRow(schemas.keySchema, schemas.keyColumns, oldRow, this.options);
        if (oldKey === null || key === null || sameKey(schemas.keyColumns, oldKey, key)) {
          return [this.record(context, key, schemas.envelope.update(before, after, source, timestamp))];
        }
        // Consumers keep rows by key, so a new key ends the old row and starts another.
        return [
          ...this.deleted(context, oldKey, schemas.envelope.delete(before, source, timestamp), [
            { key: '__debezium.newkey', schema: schemas.keySchema, value: key },
          ]),
          this.record(context, key, schemas.envelope.create(after, source, timestamp), [
            { key: '__debezium.oldkey', schema: schemas.keySchema, value: oldKey },
          ]),
        ];
      }
    }
  }

  private deleted(
    context: ChangeContext,
    key: Struct | null,
    event: Struct,
    headers: readonly RecordHeader[] = [],
  ): readonly SourceRecord[] {
    const record = this.record(context, key, event, headers);
    if (!this.options.tombstonesOnDelete) return [record];
    return [record, new SourceRecord({
      sourcePartition: this.partition,
      sourceOffset: context.sourceOffset,
      topic: record.topic,
      keySchema: record.keySchema,
      key: record.key,
      valueSchema: null,
      value: null,
      timestamp: context.timestamp,
      headers: record.headers,
    })];
  }

  private record(
    { schemas, table, timestamp, sourceOffset }: ChangeContext,
    key: Struct | null,
    value: Struct,
    headers: readonly RecordHeader[] = [],
  ): SourceRecord {
    const collection = dataCollectionId({ identifier: table.name, table: table.name });
    return augmentSourceRecordKey(new SourceRecord({
      sourcePartition: this.partition,
      sourceOffset,
      topic: this.options.topicNamingStrategy.dataChangeTopic(collection),
      keySchema: schemas.keySchema,
      key,
      valueSchema: schemas.envelope.schema,
      value,
      timestamp,
      headers,
    }), this.options.topicNamingStrategy, collection);
  }

  invalidateTable(name: string): void {
    this.tableSchemas.delete(name);
  }

  private schemasFor(table: SqliteTable): TableRecordSchemas {
    const cached = this.tableSchemas.get(table.name);
    if (cached?.signature === table.signature) return cached;
    const rowColumns = table.columns.filter((column) => matchesColumn(this.options, table.name, column.name));
    const keyColumns = table.columns.filter((column) => table.primaryKeyColumnNames.includes(column.name));
    const rowSchema = Schema.struct(
      rowColumns.map((column): SchemaFieldDefinition => ({
        name: column.name,
        schema: columnSchema(column),
      })),
      { name: 'io.debezium.connector.sqlite.' + table.name + '.Value', version: 1 },
    ).withOptional();
    const keySchema = keyColumns.length === 0
      ? null
      : Schema.struct(keyColumns.map((column): SchemaFieldDefinition => ({
        name: column.name,
        schema: columnSchema(column, true),
      })), { name: 'io.debezium.connector.sqlite.' + table.name + '.Key', version: 1 });
    const envelope = Envelope.defineSchema()
      .withName(Envelope.schemaName(rowSchema.name ?? 'io.debezium.connector.sqlite.Value'))
      .withRecord(rowSchema)
      .withSource(SQLITE_SOURCE_SCHEMA)
      .build();
    const schemas = Object.freeze({ signature: table.signature, rowSchema, rowColumns, keySchema, keyColumns, envelope });
    this.tableSchemas.set(table.name, schemas);
    return schemas;
  }
}

interface TableRecordSchemas {
  readonly signature: string;
  readonly rowSchema: Schema;
  readonly rowColumns: readonly SqliteColumn[];
  readonly keySchema: Schema | null;
  readonly keyColumns: readonly SqliteColumn[];
  readonly envelope: Envelope;
}

interface ChangeContext {
  readonly schemas: TableRecordSchemas;
  readonly table: SqliteTable;
  readonly timestamp: number;
  readonly sourceOffset: SourceOffset;
}

function sameKey(columns: readonly SqliteColumn[], left: Struct, right: Struct): boolean {
  return columns.every(({ name }) => isDeepStrictEqual(left.get(name), right.get(name)));
}

function sourceStruct(
  topicPrefix: string,
  tableName: string | null,
  changeId: bigint,
  snapshot: SqliteSnapshotMarker | 'false',
  timestamp: number,
): Struct {
  const source = new Struct(SQLITE_SOURCE_SCHEMA)
    .put('version', DEBEZIUM_VERSION)
    .put('connector', 'sqlite')
    .put('name', topicPrefix)
    .put('ts_ms', BigInt(timestamp))
    .put('snapshot', snapshot)
    .put('db', topicPrefix)
    .put('table', tableName ?? '')
    .put('change_id', changeId);
  return source.validate();
}

function convertRow(
  schema: Schema,
  columns: readonly SqliteColumn[],
  row: Readonly<Record<string, unknown>>,
  options: NormalizedSqliteConnectorOptions,
): Struct | null {
  const struct = new Struct(schema);
  for (const column of columns) {
    const field = schema.field(column.name);
    if (field === undefined) continue;
    const raw = Object.hasOwn(row, column.name) ? row[column.name] : missingColumnValue(column);
    let value: unknown;
    try {
      value = convertValue(raw, column);
    } catch (error) {
      if (error instanceof SqliteNumericPrecisionError) throw error;
      if (options.eventConvertingFailureHandlingMode === 'fail') {
        throw new ConnectDataError(
          'SQLite value for ' + column.name + ' does not match its ' + sqliteAffinity(column.declaredType) + ' affinity',
          { cause: error },
        );
      }
      if (options.eventConvertingFailureHandlingMode === 'warn') {
        options.onWarning?.('SQLite value for ' + column.name + ' does not match its declared affinity; using null');
      }
      value = null;
      if (value === null && !field.schema.optional) {
        if (field.schema.hasDefaultValue) value = field.schema.defaultValue;
        else if (options.nonnullAffinityMismatchFallback) value = fallbackValue(field.schema.type);
        else throw new ConnectDataError(
          'SQLite value for non-nullable column ' + column.name + ' does not match its declared affinity',
          { cause: error },
        );
      }
    }
    struct.put(column.name, value);
  }
  return struct.validate();
}

function missingColumnValue(column: SqliteColumn): unknown {
  const affinity = isTemporalTextType(column.declaredType) ? 'TEXT' : sqliteAffinity(column.declaredType);
  const value = parseDefaultValue(column.defaultExpression, affinity);
  return value.found ? value.value : null;
}

function convertValue(value: unknown, column: SqliteColumn): unknown {
  if (value === null || value === undefined) return null;
  const tagged = decodeTaggedValue(value);
  if (isTemporalTextType(column.declaredType)) {
    if (typeof tagged === 'string' || typeof tagged === 'number' || typeof tagged === 'bigint') return String(tagged);
    throw new TypeError('Not a temporal text value');
  }
  switch (sqliteAffinity(column.declaredType)) {
    case 'INTEGER': {
      if (typeof tagged === 'bigint') return tagged;
      if (typeof tagged === 'number' && Number.isSafeInteger(tagged)) return BigInt(tagged);
      if (typeof tagged === 'string' && /^[-+]?\d+$/.test(tagged)) return BigInt(tagged);
      throw new TypeError('Not an integer');
    }
    case 'REAL':
    case 'NUMERIC': {
      if (typeof tagged === 'bigint' && !Number.isSafeInteger(Number(tagged))) {
        throw new SqliteNumericPrecisionError(
          'SQLite value for ' + column.name + ' exceeds the exact number range. Use INTEGER or TEXT to preserve it',
        );
      }
      const number = typeof tagged === 'bigint' ? Number(tagged) :
        typeof tagged === 'number' ? tagged :
          typeof tagged === 'string' && tagged.trim().length > 0 ? Number(tagged) : Number.NaN;
      if (Number.isNaN(number)) throw new TypeError('Not a number');
      return number;
    }
    case 'TEXT':
      if (typeof tagged !== 'string') throw new TypeError('Not text');
      return tagged;
    case 'BLOB':
      if (tagged instanceof Uint8Array) return Buffer.from(tagged);
      throw new TypeError('Not a byte array');
  }
}

function decodeTaggedValue(value: unknown): unknown {
  if (!isRecord(value)) return value;
  if (typeof value.$debezium_integer === 'string') return BigInt(value.$debezium_integer);
  if (typeof value.$debezium_real === 'string') {
    if (value.$debezium_real === 'Inf') return Infinity;
    if (value.$debezium_real === '-Inf') return -Infinity;
    return Number(value.$debezium_real);
  }
  if (typeof value.$debezium_blob === 'string') return Buffer.from(value.$debezium_blob, 'hex');
  return value;
}

function columnSchema(column: SqliteColumn, required = false): Schema {
  const affinity = isTemporalTextType(column.declaredType) ? 'TEXT' : sqliteAffinity(column.declaredType);
  const type = affinity === 'INTEGER'
    ? 'int64'
    : affinity === 'TEXT'
      ? 'string'
      : affinity === 'BLOB'
        ? 'bytes'
        : 'float64';
  const optional = required ? false : !column.notNull && column.primaryKeyOrder === 0;
  // Converters write a schema's default in place of null, which would hide a NULL stored in a nullable column.
  const defaultValue = optional ? { found: false } : parseDefaultValue(column.defaultExpression, affinity);
  return Schema.primitive(type, {
    optional,
    ...(defaultValue.found ? { defaultValue: defaultValue.value } : {}),
  });
}

function isTemporalTextType(declaredType: string): boolean {
  return /^\s*(DATE|DATETIME|TIMESTAMP|TIME)\b/i.test(declaredType);
}

function parseDefaultValue(
  expression: string | null,
  affinity: 'INTEGER' | 'REAL' | 'NUMERIC' | 'TEXT' | 'BLOB',
): { readonly found: boolean; readonly value?: unknown } {
  if (expression === null || expression.length === 0) return { found: false };
  const value = expression.trim();
  if (/^null$/i.test(value)) return { found: true, value: null };
  const stringLiteral = /^'(.*)'$/s.exec(value);
  if (stringLiteral !== null) {
    const text = stringLiteral[1]!.replaceAll("''", "'");
    if (affinity === 'TEXT') return { found: true, value: text };
    if (affinity === 'INTEGER' && /^[-+]?\d+$/.test(text)) return { found: true, value: BigInt(text) };
    if ((affinity === 'REAL' || affinity === 'NUMERIC') && text.trim().length > 0) {
      const number = Number(text);
      if (!Number.isNaN(number)) return { found: true, value: number };
    }
    return { found: false };
  }
  const blobLiteral = /^x'([0-9a-f]*)'$/i.exec(value);
  if (blobLiteral !== null) {
    return affinity === 'BLOB'
      ? { found: true, value: Buffer.from(blobLiteral[1]!, 'hex') }
      : { found: false };
  }
  if (/^(?:true|false)$/i.test(value)) {
    if (affinity === 'BLOB') return { found: false };
    return { found: true, value: convertDefaultText(value.toLowerCase() === 'true' ? '1' : '0', affinity) };
  }
  if (/^[-+]?\d+(?:\.\d+)?(?:e[-+]?\d+)?$/i.test(value)) {
    if (affinity === 'BLOB') return { found: false };
    if (affinity === 'INTEGER' && !/^[-+]?\d+$/.test(value)) return { found: false };
    return { found: true, value: convertDefaultText(value, affinity) };
  }
  if (value.startsWith('(') && value.endsWith(')')) return parseDefaultValue(value.slice(1, -1), affinity);
  return { found: false };
}

function convertDefaultText(value: string, affinity: 'INTEGER' | 'REAL' | 'NUMERIC' | 'TEXT' | 'BLOB'): unknown {
  if (affinity === 'TEXT') return value;
  if (affinity === 'INTEGER') {
    if (!/^[-+]?\d+$/.test(value)) return value;
    try {
      return BigInt(value);
    } catch {
      return value;
    }
  }
  if (affinity === 'REAL' || affinity === 'NUMERIC') {
    const number = Number(value);
    return Number.isNaN(number) ? value : number;
  }
  return value;
}

function fallbackValue(type: Schema['type']): unknown {
  switch (type) {
    case 'int64': return 0n;
    case 'float32':
    case 'float64': return 0;
    case 'string': return '';
    case 'bytes': return Buffer.alloc(0);
    default: throw new ConnectDataError('SQLite affinity fallback is not available for ' + type);
  }
}

function sqliteAffinity(declaredType: string): 'INTEGER' | 'REAL' | 'NUMERIC' | 'TEXT' | 'BLOB' {
  const type = declaredType.toUpperCase();
  if (type.includes('INT')) return 'INTEGER';
  if (type.includes('CHAR') || type.includes('CLOB') || type.includes('TEXT')) return 'TEXT';
  if (type.includes('BLOB') || type.length === 0) return 'BLOB';
  if (type.includes('REAL') || type.includes('FLOA') || type.includes('DOUB')) return 'REAL';
  return 'NUMERIC';
}

function schemaChangeTable(table: SqliteTable): SchemaChangeTable {
  const columns: SchemaChangeColumn[] = table.columns.map((column, index) => ({
    name: column.name,
    jdbcType: sqliteJdbcType(column.declaredType),
    nativeType: null,
    typeName: column.declaredType || 'BLOB',
    typeExpression: column.declaredType || null,
    charsetName: null,
    length: null,
    scale: null,
    position: index + 1,
    optional: !column.notNull && column.primaryKeyOrder === 0,
    autoIncremented: false,
    generated: column.hidden === 2 || column.hidden === 3,
    comment: null,
    defaultValueExpression: column.defaultExpression,
  }));
  return {
    database: 'sqlite',
    name: table.name,
    defaultCharsetName: null,
    primaryKeyColumnNames: [...table.primaryKeyColumnNames],
    columns,
    comment: null,
  };
}

function sqliteJdbcType(declaredType: string): number {
  switch (sqliteAffinity(declaredType)) {
    case 'INTEGER': return -5;
    case 'REAL': return 8;
    case 'NUMERIC': return 2;
    case 'TEXT': return 12;
    case 'BLOB': return 2004;
  }
}

function matchesColumn(options: NormalizedSqliteConnectorOptions, table: string, column: string): boolean {
  const identifier = table + '.' + column;
  if (options.columnInclude !== null) return options.columnInclude.some((pattern) => pattern.test(identifier));
  if (options.columnExclude !== null) return !options.columnExclude.some((pattern) => pattern.test(identifier));
  return true;
}

function quoteIdentifier(value: string): string {
  return '"' + value.replaceAll('"', '""') + '"';
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value) && !(value instanceof Uint8Array);
}

export function sqliteSourceSchema(): Schema {
  return SQLITE_SOURCE_SCHEMA;
}

export function sqliteSourceStructForHistory(
  topicPrefix: string,
  tableName: string | null,
  changeId: bigint,
  timestamp: number,
): Struct {
  return sourceStruct(topicPrefix, tableName, changeId, 'false', timestamp);
}

export function sqliteQuoteIdentifier(value: string): string {
  return quoteIdentifier(value);
}
