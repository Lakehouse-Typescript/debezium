import { Buffer } from 'node:buffer';
import { ConnectDataError, Schema, Struct, type SchemaFieldDefinition } from '../connect/data.js';
import { Envelope } from '../connect/envelope.js';
import type { SourceOffset, SourcePartition } from '../connect/connector.js';
import { SourceRecord } from '../connect/record.js';
import {
  SchemaChangeRecordBuilder,
  type SchemaChangeColumn,
  type SchemaChangeTable,
  type SchemaChangeTableType,
} from '../connect/schema-change.js';
import { TransactionStructMaker, type TransactionContext } from '../connect/transaction.js';
import type { NormalizedOracleConnectorOptions } from './config.js';
import type { OracleCapturedColumn, OracleCapturedTable } from './connection.js';
import { Scn } from './scn.js';
import { ColumnMappers } from '../relational/column-mappers.js';
import { CustomConverterRegistry } from '../relational/custom-converters.js';
import { buildRelationalFieldSchema, convertRelationalValue } from '../relational/record-conversion.js';
import type { RelationalColumnMetadata } from '../relational/column-metadata.js';
import { augmentSourceRecordKey, dataCollectionId } from '../relational/topic-naming-strategy.js';
import type { SchemaHistoryTableSchema } from '../connect/schema-history.js';

export interface OracleRecordPosition {
  readonly scn: Scn;
  readonly eventSerial: string | null;
}

export class OracleRecordBuilder {
  private readonly tableSchemas = new Map<string, OracleTableSchemas>();
  private readonly transactionMaker = new TransactionStructMaker();
  private readonly schemaChangeBuilder: SchemaChangeRecordBuilder;

  constructor(
    private readonly options: NormalizedOracleConnectorOptions,
    private readonly partition: SourcePartition,
    private readonly databaseName: string,
    private readonly customConverters = new CustomConverterRegistry(),
    private readonly columnMappers = new ColumnMappers(),
  ) {
    this.schemaChangeBuilder = new SchemaChangeRecordBuilder('oracle', ORACLE_SOURCE_SCHEMA);
  }

  build(
    table: OracleCapturedTable,
    operation: 'r' | 'c' | 'u' | 'd',
    beforeRow: Readonly<Record<string, unknown>> | null,
    afterRow: Readonly<Record<string, unknown>> | null,
    position: OracleRecordPositionData,
    timestamp: Date | string | null,
    snapshot?: 'true' | 'last' | 'incremental',
    sourceOffset?: SourceOffset,
  ): SourceRecord {
    const schemas = this.schemasFor(table);
    const before = beforeRow === null ? null : mapRow(
      schemas.row, beforeRow, table, this.options, this.customConverters, this.columnMappers,
    );
    const after = afterRow === null ? null : mapRow(
      schemas.row, afterRow, table, this.options, this.customConverters, this.columnMappers,
    );
    const keyRow = afterRow ?? beforeRow;
    const key = schemas.key === null || keyRow === null
      ? null
      : mapRow(
        schemas.key,
        keyRow,
        { ...table, columns: table.columns.filter((column) => table.primaryKey.includes(column.name)) },
        this.options,
        this.customConverters,
        this.columnMappers,
      );
    const sourceTimestamp = eventTimestamp(timestamp);
    const source = new Struct(schemas.source)
      .put('version', '0.1.0')
      .put('connector', 'oracle')
      .put('name', this.options.topicPrefix)
      .put('ts_ms', BigInt(sourceTimestamp))
      .put('ts_us', BigInt(sourceTimestamp) * 1_000n)
      .put('ts_ns', BigInt(sourceTimestamp) * 1_000_000n)
      .put('snapshot', snapshot ?? 'false')
      .put('db', this.databaseName)
      .put('schema', table.schema)
      .put('table', table.name);
    if (position.eventScn.isAvailable()) source.put('scn', position.eventScn.toString());
    if (position.commitScn.isAvailable()) source.put('commit_scn', position.commitScn.toString());
    if (position.transactionId !== null) source.put('txId', position.transactionId);
    if (position.sequence !== null) source.put('ssn', position.sequence.toBigInt()!);
    if (position.rowId !== null) source.put('row_id', position.rowId);
    if (position.redoSql !== null) source.put('redo_sql', position.redoSql);
    if (position.username !== null) source.put('user_name', position.username);
    if (position.startScn.isAvailable()) source.put('start_scn', position.startScn.toString());
    const startTimestamp = nullableEventTimestamp(position.startTimestamp ?? null);
    const commitTimestamp = nullableEventTimestamp(position.commitTimestamp ?? null);
    if (startTimestamp !== null) source.put('start_ts_ms', BigInt(startTimestamp));
    if (commitTimestamp !== null) source.put('commit_ts_ms', BigInt(commitTimestamp));

    const envelope = operation === 'r'
      ? schemas.envelope.read(after, source, sourceTimestamp)
      : operation === 'c'
        ? schemas.envelope.create(after, source, sourceTimestamp)
        : operation === 'u'
          ? schemas.envelope.update(before, after, source, sourceTimestamp)
          : schemas.envelope.delete(before, source, sourceTimestamp);
    const collection = dataCollectionId({
      identifier: `${table.schema}.${table.name}`,
      schema: table.schema,
      table: table.name,
    });
    return augmentSourceRecordKey(new SourceRecord({
      sourcePartition: this.partition,
      sourceOffset: sourceOffset ?? offsetFor(position, snapshot),
      topic: schemas.topic,
      keySchema: schemas.key,
      key,
      valueSchema: schemas.envelope.schema,
      value: envelope,
      timestamp: sourceTimestamp,
    }), this.options.topicNamingStrategy, collection);
  }

  schemaChange(
    table: OracleCapturedTable | null,
    position: OracleRecordPositionData,
    timestamp: Date | string | null,
    snapshot: 'true' | 'last' | undefined = 'true',
    ddl: string | null = null,
    type: SchemaChangeTableType = 'CREATE',
    sourceTableNames: string | null = table?.name ?? null,
    sourceSchemaName: string | null = table?.schema ?? null,
  ): SourceRecord {
    const sourceTimestamp = eventTimestamp(timestamp);
    const source = new Struct(ORACLE_SOURCE_SCHEMA)
      .put('version', '0.1.0')
      .put('connector', 'oracle')
      .put('name', this.options.topicPrefix)
      .put('ts_ms', BigInt(sourceTimestamp))
      .put('ts_us', BigInt(sourceTimestamp) * 1_000n)
      .put('ts_ns', BigInt(sourceTimestamp) * 1_000_000n)
      .put('snapshot', snapshot ?? 'false')
      .put('db', this.databaseName)
      .put('schema', sourceSchemaName ?? '')
      .put('table', sourceTableNames ?? '');
    if (position.eventScn.isAvailable()) source.put('scn', position.eventScn.toString());
    if (position.commitScn.isAvailable()) source.put('commit_scn', position.commitScn.toString());
    if (position.transactionId !== null) source.put('txId', position.transactionId);
    if (position.sequence !== null) source.put('ssn', position.sequence.toBigInt()!);
    if (position.redoSql !== null) source.put('redo_sql', position.redoSql);
    if (position.username !== null) source.put('user_name', position.username);
    if (position.startScn.isAvailable()) source.put('start_scn', position.startScn.toString());
    const startTimestamp = nullableEventTimestamp(position.startTimestamp ?? null);
    const commitTimestamp = nullableEventTimestamp(position.commitTimestamp ?? null);
    if (startTimestamp !== null) source.put('start_ts_ms', BigInt(startTimestamp));
    if (commitTimestamp !== null) source.put('commit_ts_ms', BigInt(commitTimestamp));

    const columns: SchemaChangeColumn[] = (table?.columns ?? []).map((column) => ({
      name: column.name,
      jdbcType: oracleJdbcType(column.typeName),
      nativeType: null,
      typeName: column.typeName,
      typeExpression: oracleTypeExpression(column),
      charsetName: null,
      length: oracleColumnLength(column),
      scale: column.scale,
      position: column.ordinal,
      optional: column.nullable,
      autoIncremented: column.identity ?? false,
      generated: column.virtual ?? false,
      comment: this.options.includeSchemaComments ? column.comment ?? null : null,
      defaultValueExpression: column.defaultValueExpression ?? null,
    }));
    const schemaTable: SchemaChangeTable | null = table === null ? null : {
      database: this.databaseName,
      name: table.name,
      defaultCharsetName: null,
      primaryKeyColumnNames: [...table.primaryKey],
      columns,
      comment: this.options.includeSchemaComments ? table.comment ?? null : null,
    };
    return this.schemaChangeBuilder.create({
      topicPrefix: this.options.topicNamingStrategy.schemaChangeTopic(),
      sourcePartition: this.partition,
      sourceOffset: offsetFor(position, snapshot),
      source: source.validate(),
      databaseName: this.databaseName,
      schemaName: sourceSchemaName,
      ddl,
      tableChanges: table === null ? [] : [{
        type,
        id: `${this.databaseName}.${table.schema}.${table.name}`,
        database: this.databaseName,
        name: table.name,
        table: schemaTable,
      }],
      timestamp: sourceTimestamp,
    });
  }

  schemaHistoryTable(table: OracleCapturedTable): SchemaHistoryTableSchema {
    return Object.freeze({
      defaultCharsetName: null,
      comment: table.comment ?? null,
      primaryKeyColumnNames: Object.freeze([...table.primaryKey]),
      columns: Object.freeze(table.columns.map((column) => Object.freeze({
        name: column.name,
        jdbcType: oracleJdbcType(column.typeName),
        typeName: column.typeName,
        typeExpression: oracleTypeExpression(column),
        length: oracleColumnLength(column),
        scale: column.scale,
        position: column.ordinal,
        optional: column.nullable,
        autoIncremented: column.identity ?? false,
        generated: column.virtual ?? false,
        comment: column.comment ?? null,
        hasDefaultValue: column.defaultValueExpression != null,
        ...(column.defaultValueExpression == null ? {} : { defaultValueExpression: column.defaultValueExpression }),
        ...(['VARCHAR2', 'NVARCHAR2'].includes(column.typeName.toUpperCase()) &&
          column.dataLength !== undefined && column.dataLength !== null
          ? { oracle: Object.freeze({ octetLength: column.dataLength }) }
          : {}),
      }))),
      attributes: Object.freeze([]),
    });
  }

  invalidateTableSchema(schema: string, table: string): void {
    this.tableSchemas.delete(`${schema}.${table}`);
  }

  tombstone(record: SourceRecord): SourceRecord {
    return new SourceRecord({
      sourcePartition: record.sourcePartition,
      sourceOffset: record.sourceOffset,
      topic: record.topic,
      keySchema: record.keySchema,
      key: record.key,
      value: null,
      timestamp: record.timestamp,
    });
  }

  addTransactionBlock(record: SourceRecord, context: TransactionContext, order: number): void {
    if (!(record.value instanceof Struct)) throw new ConnectDataError('Oracle transaction metadata requires an envelope struct');
    record.value.put('transaction', this.transactionMaker.buildTransactionBlock(context, order));
  }

  transactionBoundary(
    status: 'BEGIN' | 'END',
    transactionId: string,
    totalEventCount: number,
    perCollectionCounts: ReadonlyMap<string, number>,
    timestamp: number,
    sourceOffset: SourceOffset,
  ): SourceRecord {
    const context = Object.freeze({ transactionId, totalEventCount, perDataCollectionEventCount: perCollectionCounts });
    const schemas = this.transactionMaker.schemas;
    const value = status === 'BEGIN'
      ? this.transactionMaker.buildBeginTransactionValue(context, timestamp)
      : this.transactionMaker.buildEndTransactionValue(context, timestamp);
    return new SourceRecord({
      sourcePartition: this.partition,
      sourceOffset,
      topic: this.options.topicNamingStrategy.transactionTopic(),
      keySchema: schemas.key,
      key: this.transactionMaker.buildTransactionKey(transactionId),
      valueSchema: schemas.value,
      value,
      timestamp,
    });
  }

  private schemasFor(table: OracleCapturedTable): OracleTableSchemas {
    const id = `${table.schema}.${table.name}`;
    const cached = this.tableSchemas.get(id);
    if (cached !== undefined) return cached;
    const topic = this.options.topicNamingStrategy.dataChangeTopic(dataCollectionId({
      identifier: `${table.schema}.${table.name}`,
      schema: table.schema,
      table: table.name,
    }));
    const row = Schema.struct(table.columns.map((column): SchemaFieldDefinition => ({
      name: column.name,
      schema: buildRelationalFieldSchema(
        oracleColumnMetadata(table, column),
        columnSchema(column, this.options),
        this.customConverters,
        this.columnMappers,
      ),
    })), { name: `${topic}.Value` }).withOptional();
    const keyColumns = table.columns.filter((column) => table.primaryKey.includes(column.name));
    const key = keyColumns.length === 0
      ? null
      : Schema.struct(keyColumns.map((column) => ({
        name: column.name,
        schema: buildRelationalFieldSchema(
          oracleColumnMetadata(table, column),
          columnSchema(column, this.options),
          this.customConverters,
          this.columnMappers,
        ),
      })), {
        name: `${topic}.Key`,
      });
    const source = ORACLE_SOURCE_SCHEMA;
    const envelope = Envelope.defineSchema()
      .withRecord(row)
      .withSource(source)
      .withName(`${topic}.Envelope`)
      .build();
    const schemas = Object.freeze({ topic, row, key, source, envelope });
    this.tableSchemas.set(id, schemas);
    return schemas;
  }
}

export interface OracleRecordPositionData {
  readonly eventScn: Scn;
  readonly startScn: Scn;
  readonly commitScn: Scn;
  readonly snapshotScn: Scn | null;
  readonly transactionId: string | null;
  readonly sequence: Scn | null;
  readonly rowId: string | null;
  readonly redoSql: string | null;
  readonly username: string | null;
  readonly startTimestamp?: Date | string | null;
  readonly commitTimestamp?: Date | string | null;
  readonly pendingTransactions?: ReadonlyMap<string, Scn>;
  readonly adapter?: 'LogMiner' | 'OLR';
  readonly offsetScn?: Scn;
  readonly scnIndex?: bigint;
}

export function oraclePositionFromOffset(offset: SourceOffset | null): Scn | null {
  if (offset === null) return null;
  const commitScn = offset.commit_scn;
  const scn = offset.scn;
  if (typeof commitScn === 'string' || typeof commitScn === 'bigint' || typeof commitScn === 'number') {
    return Scn.valueOf(commitScn);
  }
  if (typeof scn === 'string' || typeof scn === 'bigint' || typeof scn === 'number') return Scn.valueOf(scn);
  return null;
}

export function oracleOffsetFor(
  position: OracleRecordPositionData,
  snapshot?: 'true' | 'last' | 'incremental',
): SourceOffset {
  const positionScn = position.adapter === 'OLR'
    ? position.offsetScn ?? position.commitScn
    : position.eventScn;
  return Object.freeze({
    scn: positionScn.toString(),
    ...(position.adapter === 'OLR' ? {} : { commit_scn: position.commitScn.toString() }),
    ...(position.transactionId === null ? {} : { txId: position.transactionId }),
    ...(position.sequence === null ? {} : { ssn: position.sequence.toString() }),
    ...(position.scnIndex === undefined ? {} : { scn_idx: position.scnIndex }),
    ...(position.snapshotScn === null ? {} : { snapshot_scn: position.snapshotScn.toString() }),
    ...encodePendingTransactions(position.pendingTransactions),
    ...(snapshot === undefined ? {} : {
      snapshot,
      snapshot_completed: snapshot === 'last',
      ...(snapshot === 'true' || snapshot === 'last' ? { snapshot_scn: position.eventScn.toString() } : {}),
    }),
  });
}

export function oraclePendingTransactionsFromOffset(offset: SourceOffset | null): Map<string, Scn> {
  const encoded = offset?.snapshot_pending_tx;
  if (typeof encoded !== 'string' || encoded.length === 0) return new Map();
  const transactions = new Map<string, Scn>();
  for (const item of encoded.split(',')) {
    const separator = item.indexOf(':');
    if (separator <= 0) continue;
    const transactionId = item.slice(0, separator).trim();
    const startScn = item.slice(separator + 1).trim();
    if (transactionId.length === 0 || !/^\d+$/.test(startScn)) continue;
    transactions.set(transactionId, Scn.valueOf(startScn));
  }
  return transactions;
}

function encodePendingTransactions(pendingTransactions: ReadonlyMap<string, Scn> | undefined): SourceOffset {
  if (pendingTransactions === undefined || pendingTransactions.size === 0) return Object.freeze({});
  const encoded = [...pendingTransactions.entries()]
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([transactionId, startScn]) => `${transactionId}:${startScn}`)
    .join(',');
  return Object.freeze({ snapshot_pending_tx: encoded });
}

function oracleSourceSchema(): Schema {
  const optionalString = Schema.primitive('string', { optional: true });
  const optionalLong = Schema.primitive('int64', { optional: true });
  const optionalInt = Schema.primitive('int32', { optional: true });
  const snapshot = Schema.primitive('string', {
    name: 'io.debezium.data.Enum',
    version: 1,
    optional: true,
    defaultValue: 'false',
    parameters: { allowed: 'true,first,first_in_data_collection,last_in_data_collection,last,false,incremental' },
  });
  return Schema.struct([
    { name: 'version', schema: Schema.STRING_SCHEMA },
    { name: 'connector', schema: Schema.STRING_SCHEMA },
    { name: 'name', schema: Schema.STRING_SCHEMA },
    { name: 'ts_ms', schema: Schema.INT64_SCHEMA },
    { name: 'snapshot', schema: snapshot },
    { name: 'db', schema: Schema.STRING_SCHEMA },
    { name: 'sequence', schema: optionalString },
    { name: 'ts_us', schema: optionalLong },
    { name: 'ts_ns', schema: optionalLong },
    { name: 'schema', schema: Schema.STRING_SCHEMA },
    { name: 'table', schema: Schema.STRING_SCHEMA },
    { name: 'txId', schema: optionalString },
    { name: 'txSeq', schema: optionalLong },
    { name: 'scn', schema: optionalString },
    { name: 'commit_scn', schema: optionalString },
    { name: 'lcr_position', schema: optionalString },
    { name: 'rollback_segment_id', schema: optionalString },
    { name: 'ssn', schema: optionalLong },
    { name: 'redo_thread', schema: optionalInt },
    { name: 'user_name', schema: optionalString },
    { name: 'redo_sql', schema: optionalString },
    { name: 'row_id', schema: optionalString },
    { name: 'commit_ts_ms', schema: optionalLong },
    { name: 'start_scn', schema: optionalString },
    { name: 'start_ts_ms', schema: optionalLong },
  ], { name: 'io.debezium.connector.oracle.Source', version: 1 });
}

const ORACLE_SOURCE_SCHEMA = oracleSourceSchema();

function oracleJdbcType(typeName: string): number {
  switch (typeName.toUpperCase()) {
    case 'NUMBER':
    case 'DECIMAL':
    case 'DEC': return 2;
    case 'FLOAT': return 6;
    case 'BINARY_FLOAT': return 100;
    case 'BINARY_DOUBLE': return 101;
    case 'VARCHAR2': return 12;
    case 'NVARCHAR2': return -9;
    case 'CHAR': return 1;
    case 'NCHAR': return -15;
    case 'CLOB': return 2005;
    case 'NCLOB': return 2011;
    case 'BLOB': return 2004;
    case 'BFILE': return -13;
    case 'RAW': return -2;
    case 'LONG RAW': return -4;
    case 'LONG': return -1;
    case 'DATE': return 93;
    case 'TIMESTAMP': return 93;
    case 'TIMESTAMP WITH TIME ZONE': return -101;
    case 'TIMESTAMP WITH LOCAL TIME ZONE': return -102;
    case 'INTERVAL YEAR TO MONTH': return -103;
    case 'INTERVAL DAY TO SECOND': return -104;
    case 'BOOLEAN': return 16;
    case 'XMLTYPE': return 2009;
    case 'ROWID':
    case 'UROWID': return 12;
    default: return 1111;
  }
}

function oracleTypeExpression(column: OracleCapturedColumn): string {
  const typeName = column.typeName.toUpperCase();
  if ((typeName === 'NUMBER' || typeName === 'DECIMAL' || typeName === 'DEC') && column.precision !== null) {
    return `${typeName}(${column.precision}${column.scale === null ? '' : `,${column.scale}`})`;
  }
  if (['VARCHAR2', 'NVARCHAR2', 'CHAR', 'NCHAR', 'RAW'].includes(typeName)) {
    return `${typeName}(${column.charLength ?? column.dataLength ?? 0})`;
  }
  return typeName;
}

function oracleColumnLength(column: OracleCapturedColumn): number | null {
  const typeName = column.typeName.toUpperCase();
  if (['NUMBER', 'DECIMAL', 'DEC', 'FLOAT'].includes(typeName)) return column.precision;
  if (['VARCHAR2', 'NVARCHAR2', 'CHAR', 'NCHAR'].includes(typeName)) return column.charLength ?? column.dataLength ?? null;
  if (['RAW', 'LONG RAW'].includes(typeName)) return column.dataLength ?? null;
  return null;
}

function oracleColumnMetadata(table: OracleCapturedTable, column: OracleCapturedColumn): RelationalColumnMetadata {
  const jdbcType = oracleJdbcType(column.typeName);
  const defaultValueExpression = column.defaultValueExpression ?? null;
  return Object.freeze({
    name: column.name,
    dataCollection: `${table.schema}.${table.name}`,
    jdbcType,
    nativeType: jdbcType,
    typeName: column.typeName,
    typeExpression: oracleTypeExpression(column),
    length: oracleColumnLength(column),
    scale: column.scale,
    optional: column.nullable,
    hasDefaultValue: defaultValueExpression !== null,
    defaultValue: defaultValueExpression,
    charsetName: null,
    comment: column.comment ?? null,
  });
}

function columnSchema(
  column: OracleCapturedColumn,
  options: Pick<NormalizedOracleConnectorOptions, 'decimalHandlingMode' | 'intervalHandlingMode'>,
): Schema {
  const optional = column.nullable;
  const typeName = column.typeName.toUpperCase();
  if (isOracleNumericType(typeName)) {
    if (options.decimalHandlingMode === 'string') return Schema.primitive('string', { optional });
    if (options.decimalHandlingMode === 'double') return Schema.primitive('float64', { optional });
  }
  if (typeName === 'FLOAT') return variableScaleDecimalSchema(optional);
  if (typeName === 'NUMBER' || typeName === 'DECIMAL' || typeName === 'DEC') {
    const scale = column.scale;
    const precision = column.precision;
    if (scale === null) return variableScaleDecimalSchema(optional);
    if (scale <= 0) {
      const width = (precision ?? 0) - scale;
      if (width < 3) return Schema.primitive('int8', { optional });
      if (width < 5) return Schema.primitive('int16', { optional });
      if (width < 10) return Schema.primitive('int32', { optional });
      if (width < 19) return Schema.primitive('int64', { optional });
    }
    return Schema.primitive('bytes', {
      name: 'org.apache.kafka.connect.data.Decimal',
      optional,
      parameters: { scale: String(scale ?? 0), 'connect.decimal.precision': String(precision ?? 38) },
    });
  }
  switch (typeName) {
    case 'BINARY_FLOAT': return Schema.primitive('float32', { optional });
    case 'BINARY_DOUBLE': return Schema.primitive('float64', { optional });
    case 'DATE': return Schema.primitive('string', { name: 'io.debezium.time.ZonedTimestamp', optional });
    case 'TIMESTAMP':
    case 'TIMESTAMP WITH TIME ZONE':
    case 'TIMESTAMP WITH LOCAL TIME ZONE':
      return Schema.primitive('string', { name: 'io.debezium.time.ZonedTimestamp', optional });
    case 'BLOB':
    case 'RAW':
    case 'LONG RAW':
      return Schema.primitive('bytes', { optional });
    case 'BOOLEAN': return Schema.primitive('boolean', { optional });
    case 'JSON':
      return Schema.primitive('string', { name: 'io.debezium.data.Json', version: 1, optional });
    case 'INTERVAL YEAR TO MONTH':
    case 'INTERVAL DAY TO SECOND':
      return options.intervalHandlingMode === 'string'
        ? Schema.primitive('string', { name: 'io.debezium.time.Interval', version: 1, optional })
        : Schema.primitive('int64', { name: 'io.debezium.time.MicroDuration', version: 1, optional });
    case 'CLOB':
    case 'NCLOB':
    case 'LONG':
    case 'XMLTYPE':
    case 'ROWID':
    case 'UROWID':
    default:
      return Schema.primitive('string', { optional });
  }
}

function variableScaleDecimalSchema(optional: boolean): Schema {
  return Schema.struct([
    { name: 'scale', schema: Schema.INT32_SCHEMA },
    { name: 'value', schema: Schema.BYTES_SCHEMA },
  ], { name: 'io.debezium.data.VariableScaleDecimal', version: 1, optional });
}

interface OracleTableSchemas {
  readonly topic: string;
  readonly row: Schema;
  readonly key: Schema | null;
  readonly source: Schema;
  readonly envelope: Envelope;
}

function mapRow(
  schema: Schema,
  row: Readonly<Record<string, unknown>>,
  table: OracleCapturedTable,
  options: Pick<NormalizedOracleConnectorOptions, 'decimalHandlingMode' | 'intervalHandlingMode'>,
  customConverters: CustomConverterRegistry,
  columnMappers: ColumnMappers,
): Struct {
  const struct = new Struct(schema);
  for (const column of table.columns) {
    const field = schema.field(column.name);
    if (field === undefined) continue;
    struct.put(column.name, convertRelationalValue(
      oracleColumnMetadata(table, column),
      row[column.name],
      field.schema,
      customConverters,
      columnMappers,
      (value, outputSchema) => convertValue(value, column, outputSchema, options),
    ));
  }
  return struct.validate();
}

function convertValue(
  value: unknown,
  column: OracleCapturedColumn,
  schema: Schema,
  options: Pick<NormalizedOracleConnectorOptions, 'decimalHandlingMode' | 'intervalHandlingMode'>,
): unknown {
  if (isOracleNumericType(column.typeName)) {
    if (options.decimalHandlingMode === 'string') return numericString(value, column.name);
    if (options.decimalHandlingMode === 'double') {
      const number = typeof value === 'number' ? value : Number(value);
      if (!Number.isFinite(number)) throw new ConnectDataError(`Oracle numeric value for ${column.name} is invalid`);
      return number;
    }
  }
  const typeName = column.typeName.toUpperCase();
  if (typeName === 'INTERVAL YEAR TO MONTH' || typeName === 'INTERVAL DAY TO SECOND') {
    return options.intervalHandlingMode === 'string'
      ? oracleIntervalString(value, column)
      : oracleIntervalMicroseconds(value, column);
  }
  if (schema.name === 'io.debezium.data.Json') {
    return typeof value === 'string' ? value : JSON.stringify(value);
  }
  if (schema.type === 'struct' && schema.name === 'io.debezium.data.VariableScaleDecimal') {
    const parts = decimalParts(String(value));
    return new Struct(schema).put('scale', parts.scale).put('value', decimalBytes(parts.unscaled)).validate();
  }
  if (schema.name === 'org.apache.kafka.connect.data.Decimal') {
    const scale = Number(schema.parameters.scale ?? 0);
    return decimalBytes(scaleValue(decimalParts(String(value)), scale));
  }
  if (schema.type === 'boolean') return value === true || value === 1 || value === '1' || value === 'TRUE';
  if (schema.type === 'int8' || schema.type === 'int16' || schema.type === 'int32') {
    const number = typeof value === 'number' ? value : Number(value);
    if (!Number.isSafeInteger(number)) throw new ConnectDataError(`Oracle integer value for ${column.name} is not exact`);
    return number;
  }
  if (schema.type === 'int64') return toLong(value, column.name);
  if (schema.type === 'float32' || schema.type === 'float64') {
    const number = typeof value === 'number' ? value : Number(value);
    if (!Number.isFinite(number)) throw new ConnectDataError(`Oracle floating-point value for ${column.name} is invalid`);
    return number;
  }
  if (schema.type === 'bytes') {
    if (value instanceof Uint8Array) return Buffer.from(value);
    throw new ConnectDataError(`Oracle binary value for ${column.name} is not a byte array`);
  }
  if (schema.name === 'io.debezium.time.ZonedTimestamp') {
    const timestamp = value instanceof Date ? value.toISOString() : normalizeZonedTimestamp(String(value));
    if (/Z$|[+-]\d{2}:\d{2}$/.test(timestamp)) return timestamp;
    return `${timestamp}Z`;
  }
  if (value instanceof Date) return value.toISOString();
  if (typeof value === 'string') return value;
  if (typeof value === 'object') return JSON.stringify(value);
  return String(value);
}

function isOracleNumericType(typeName: string): boolean {
  return ['NUMBER', 'FLOAT', 'DECIMAL', 'DEC'].includes(typeName.toUpperCase());
}

function numericString(value: unknown, fieldName: string): string {
  if (typeof value === 'string') return value;
  if ((typeof value === 'number' && Number.isFinite(value)) || typeof value === 'bigint') return String(value);
  throw new ConnectDataError(`Oracle numeric value for ${fieldName} is invalid`);
}

function oracleIntervalMicroseconds(value: unknown, column: OracleCapturedColumn): bigint {
  const field = (name: string): bigint => intervalInteger(value, name, column.name);
  let microseconds: bigint;
  if (column.typeName.toUpperCase() === 'INTERVAL YEAR TO MONTH') {
    const months = field('years') * 12n + field('months');
    microseconds = months * 2_629_800_000_000n;
  } else {
    const days = field('days');
    const hours = field('hours');
    const minutes = field('minutes');
    const seconds = field('seconds');
    const fractionalSeconds = field('fseconds');
    const nanos = (((((days * 24n + hours) * 60n + minutes) * 60n + seconds) * 1_000_000_000n) + fractionalSeconds);
    microseconds = nanos / 1_000n;
  }
  const minimum = -(1n << 63n);
  const maximum = (1n << 63n) - 1n;
  return microseconds < minimum ? minimum : microseconds > maximum ? maximum : microseconds;
}

function oracleIntervalString(value: unknown, column: OracleCapturedColumn): string {
  const field = (name: string): bigint => intervalInteger(value, name, column.name);
  if (column.typeName.toUpperCase() === 'INTERVAL YEAR TO MONTH') {
    return `P${field('years')}Y${field('months')}M0DT0H0M0S`;
  }
  const secondsNanos = field('seconds') * 1_000_000_000n + field('fseconds');
  const sign = secondsNanos < 0n ? '-' : '';
  const absoluteNanos = secondsNanos < 0n ? -secondsNanos : secondsNanos;
  const wholeSeconds = absoluteNanos / 1_000_000_000n;
  const fractionalNanos = absoluteNanos % 1_000_000_000n;
  const fraction = fractionalNanos === 0n
    ? ''
    : `.${fractionalNanos.toString().padStart(9, '0').replace(/0+$/, '')}`;
  return `P0Y0M${field('days')}DT${field('hours')}H${field('minutes')}M${sign}${wholeSeconds}${fraction}S`;
}

function intervalInteger(value: unknown, fieldName: string, columnName: string): bigint {
  if (typeof value !== 'object' || value === null) {
    throw new ConnectDataError(`Oracle interval value for ${columnName} is invalid`);
  }
  const fieldValue = (value as Readonly<Record<string, unknown>>)[fieldName];
  if (fieldValue === undefined || fieldValue === null) return 0n;
  if (typeof fieldValue === 'bigint') return fieldValue;
  if (typeof fieldValue === 'number' && Number.isSafeInteger(fieldValue)) return BigInt(fieldValue);
  throw new ConnectDataError(`Oracle interval component ${fieldName} for ${columnName} is invalid`);
}

function toLong(value: unknown, fieldName: string): bigint {
  if (typeof value === 'bigint') return value;
  if (typeof value === 'number' && Number.isSafeInteger(value)) return BigInt(value);
  if (typeof value === 'string' && /^[-+]?\d+$/.test(value)) return BigInt(value);
  throw new ConnectDataError(`Oracle integer value for ${fieldName} is invalid`);
}

function decimalParts(value: string): { readonly unscaled: bigint; readonly scale: number } {
  const match = /^([+-]?)(\d+)(?:\.(\d*))?(?:[eE]([+-]?\d+))?$/.exec(value.trim());
  if (match === null) throw new ConnectDataError(`Oracle decimal value ${value} is invalid`);
  const fraction = match[3] ?? '';
  const exponent = Number(match[4] ?? 0);
  if (!Number.isSafeInteger(exponent)) throw new ConnectDataError(`Oracle decimal exponent in ${value} is invalid`);
  const digits = `${match[2]}${fraction}`;
  const decimalPosition = match[2]!.length + exponent;
  const expanded = decimalPosition <= 0
    ? `0.${'0'.repeat(-decimalPosition)}${digits}`
    : decimalPosition >= digits.length
      ? `${digits}${'0'.repeat(decimalPosition - digits.length)}`
      : `${digits.slice(0, decimalPosition)}.${digits.slice(decimalPosition)}`;
  const decimal = /^([+-]?)(\d+)(?:\.(\d*))?$/.exec(expanded);
  if (decimal === null) throw new ConnectDataError(`Oracle decimal value ${value} is invalid`);
  const scale = (decimal[3] ?? '').length;
  const magnitude = BigInt(`${decimal[2]}${decimal[3] ?? ''}`);
  return { unscaled: decimal[1] === '-' ? -magnitude : magnitude, scale };
}

function scaleValue(parts: { readonly unscaled: bigint; readonly scale: number }, scale: number): bigint {
  if (parts.scale > scale) {
    const divisor = 10n ** BigInt(parts.scale - scale);
    if (parts.unscaled % divisor !== 0n) throw new ConnectDataError(`Oracle decimal value cannot be represented at scale ${scale}`);
    return parts.unscaled / divisor;
  }
  return parts.unscaled * 10n ** BigInt(scale - parts.scale);
}

function decimalBytes(value: bigint): Buffer {
  if (value === 0n) return Buffer.from([0]);
  let length = 1;
  if (value > 0n) while (value >= (1n << BigInt(length * 8 - 1))) length++;
  else while (value < -(1n << BigInt(length * 8 - 1))) length++;
  let encoded = value < 0n ? (1n << BigInt(length * 8)) + value : value;
  const output = Buffer.alloc(length);
  for (let index = length - 1; index >= 0; index--) {
    output[index] = Number(encoded & 0xffn);
    encoded >>= 8n;
  }
  return output;
}

function eventTimestamp(value: Date | string | null): number {
  let normalized: Date | string | null = value;
  if (typeof value === 'string') {
    normalized = normalizeZonedTimestamp(value);
    if (!/Z$|[+-]\d{2}:\d{2}$/.test(normalized)) normalized += 'Z';
  }
  const timestamp = normalized instanceof Date ? normalized.getTime() : normalized === null ? Date.now() : Date.parse(normalized);
  if (!Number.isSafeInteger(timestamp)) throw new ConnectDataError('Oracle event timestamp is invalid');
  return timestamp;
}

function nullableEventTimestamp(value: Date | string | null): number | null {
  return value === null ? null : eventTimestamp(value);
}

function normalizeZonedTimestamp(value: string): string {
  let timestamp = value.trim().replace(' ', 'T');
  timestamp = timestamp.replace(/\s+(Z|UTC|GMT|[+-]\d{2}:?\d{2})$/, '$1');
  timestamp = timestamp.replace(/([+-]\d{2})(\d{2})$/, '$1:$2');
  if (/UTC$|GMT$/.test(timestamp)) timestamp = `${timestamp.slice(0, -3)}Z`;
  return timestamp;
}

function offsetFor(position: OracleRecordPositionData, snapshot?: 'true' | 'last' | 'incremental'): SourceOffset {
  return oracleOffsetFor(position, snapshot);
}
