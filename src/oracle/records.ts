import { Buffer } from 'node:buffer';
import { ConnectDataError, Schema, Struct, type SchemaFieldDefinition } from '../connect/data.js';
import { Envelope } from '../connect/envelope.js';
import type { SourceOffset, SourcePartition } from '../connect/connector.js';
import { SourceRecord, type RecordHeader } from '../connect/record.js';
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
import {
  isOracleTemporalType,
  oracleBaseTypeName,
  oracleDateTimeFromEpochNanos,
  oracleEpochNanos,
  oracleZonedTimestamp,
  parseOracleDateTime,
  type OracleDateTime,
} from './temporal.js';
import type { SchemaHistoryTableSchema } from '../connect/schema-history.js';
import { DEBEZIUM_VERSION } from '../core/version.js';
import { decimalSchema } from '../connect/decimal.js';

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
    headers: readonly RecordHeader[] = [],
  ): SourceRecord {
    const schemas = this.schemasFor(table);
    const before = beforeRow === null ? null : mapRow(
      schemas.row, beforeRow, table, this.options, this.customConverters, this.columnMappers,
    );
    const after = afterRow === null ? null : mapRow(
      schemas.row, afterRow, table, this.options, this.customConverters, this.columnMappers,
    );
    const keyRow = afterRow ?? beforeRow;
    const key = keyRow === null ? null : this.key(table, keyRow);
    const sourceTimestamp = eventTimestamp(timestamp);
    const source = new Struct(schemas.source)
      .put('version', DEBEZIUM_VERSION)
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
      headers,
    }), this.options.topicNamingStrategy, collection);
  }

  /** Builds the old and new message keys of an update that changed the primary key, or null when it did not. */
  changedKey(
    table: OracleCapturedTable,
    beforeRow: Readonly<Record<string, unknown>>,
    afterRow: Readonly<Record<string, unknown>>,
  ): { readonly schema: Schema; readonly before: Struct; readonly after: Struct } | null {
    const schema = this.schemasFor(table).key;
    if (schema === null) return null;
    const before = this.key(table, beforeRow)!;
    const after = this.key(table, afterRow)!;
    return sameValue(before, after) ? null : Object.freeze({ schema, before, after });
  }

  private key(table: OracleCapturedTable, row: Readonly<Record<string, unknown>>): Struct | null {
    const schema = this.schemasFor(table).key;
    return schema === null ? null : mapRow(
      schema,
      row,
      { ...table, columns: table.columns.filter((column) => table.primaryKey.includes(column.name)) },
      this.options,
      this.customConverters,
      this.columnMappers,
    );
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
      .put('version', DEBEZIUM_VERSION)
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

  invalidateTableSchemas(): void {
    this.tableSchemas.clear();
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
      headers: record.headers,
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
  /** The lowest SCN from which redo is needed to continue after this position. */
  readonly resumeScn?: Scn;
  /** How many changes of the transaction have been read up to and including this one. */
  readonly transactionSequence?: number;
  /** Transactions that committed at the same SCN and were emitted before this one. */
  readonly completedTransactions?: readonly string[];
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
    ...(position.transactionSequence === undefined ? {} : { transaction_seq: position.transactionSequence }),
    ...(position.completedTransactions === undefined || position.completedTransactions.length === 0
      ? {}
      : { commit_txs: position.completedTransactions.join(',') }),
    ...(position.resumeScn === undefined ? {} : { resume_scn: position.resumeScn.toString() }),
    ...(position.snapshotScn === null ? {} : { snapshot_scn: position.snapshotScn.toString() }),
    ...(snapshot === undefined ? {} : {
      snapshot,
      snapshot_completed: snapshot === 'last',
      ...(snapshot === 'true' || snapshot === 'last' ? { snapshot_scn: position.eventScn.toString() } : {}),
    }),
  });
}

/** The point in the committed redo stream up to which every change has been delivered. */
export interface OracleStreamPosition {
  readonly commitScn: Scn;
  readonly resumeScn: Scn;
  /** Transactions at commitScn that are fully delivered, or null when all of them are. */
  readonly completedTransactions: readonly string[] | null;
  /** The transaction at commitScn that is only delivered up to transactionSequence. */
  readonly transactionId: string | null;
  readonly transactionSequence: number;
}

export function oracleStreamPositionFromOffset(offset: SourceOffset | null): OracleStreamPosition | null {
  const commitScn = oraclePositionFromOffset(offset);
  if (offset === null || commitScn === null) return null;
  const resumeScn = offset.resume_scn;
  // Kafka, Redis, and Java's offset files return every integer as a bigint.
  const sequence = typeof offset.transaction_seq === 'bigint' ? Number(offset.transaction_seq) : offset.transaction_seq;
  return Object.freeze({
    commitScn,
    resumeScn: typeof resumeScn === 'string'
      ? Scn.valueOf(resumeScn)
      : [...legacyPendingTransactions(offset)].reduce(
        (lowest, startScn) => startScn.compareTo(lowest) < 0 ? startScn : lowest,
        commitScn,
      ),
    completedTransactions: typeof sequence !== 'number'
      ? null
      : typeof offset.commit_txs === 'string' ? Object.freeze(offset.commit_txs.split(',')) : Object.freeze([]),
    transactionId: typeof sequence === 'number' && typeof offset.txId === 'string' ? offset.txId : null,
    transactionSequence: typeof sequence === 'number' ? sequence : 0,
  });
}

function legacyPendingTransactions(offset: SourceOffset): readonly Scn[] {
  const encoded = offset.snapshot_pending_tx;
  if (typeof encoded !== 'string') return [];
  return encoded.split(',').flatMap((item) => {
    const startScn = item.slice(item.indexOf(':') + 1).trim();
    return /^[1-9]\d*$/.test(startScn) ? [Scn.valueOf(startScn)] : [];
  });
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
  switch (oracleBaseTypeName(typeName)) {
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
  const typeName = oracleBaseTypeName(column.typeName);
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
      const width = (precision ?? MAX_NUMBER_PRECISION) - scale;
      if (width < 3) return Schema.primitive('int8', { optional });
      if (width < 5) return Schema.primitive('int16', { optional });
      if (width < 10) return Schema.primitive('int32', { optional });
      if (width < 19) return Schema.primitive('int64', { optional });
    }
    return decimalSchema(scale ?? 0, { optional, precision: precision ?? MAX_NUMBER_PRECISION });
  }
  switch (typeName) {
    case 'BINARY_FLOAT': return Schema.primitive('float32', { optional });
    case 'BINARY_DOUBLE': return Schema.primitive('float64', { optional });
    case 'DATE': return Schema.primitive('int64', { name: 'io.debezium.time.Timestamp', version: 1, optional });
    case 'TIMESTAMP': {
      const precision = timestampPrecision(column);
      const name = precision <= 3 ? 'Timestamp' : precision <= 6 ? 'MicroTimestamp' : 'NanoTimestamp';
      return Schema.primitive('int64', { name: `io.debezium.time.${name}`, version: 1, optional });
    }
    case 'TIMESTAMP WITH TIME ZONE':
    case 'TIMESTAMP WITH LOCAL TIME ZONE':
      return Schema.primitive('string', { name: 'io.debezium.time.ZonedTimestamp', version: 1, optional });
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

// Oracle leaves DATA_PRECISION empty for INTEGER and NUMBER(*, scale), which hold up to 38 digits.
const MAX_NUMBER_PRECISION = 38;

function timestampPrecision(column: OracleCapturedColumn): number {
  return column.scale ?? Number(/\((\d+)\)/.exec(column.typeName)?.[1] ?? 6);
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
  const typeName = oracleBaseTypeName(column.typeName);
  if (isOracleTemporalType(typeName)) return convertTemporal(value, column, schema);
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
    return floatingPoint(value, column.name);
  }
  if (schema.type === 'bytes') {
    if (value instanceof Uint8Array) return Buffer.from(value);
    throw new ConnectDataError(`Oracle binary value for ${column.name} is not a byte array`);
  }
  if (value instanceof Date) return value.toISOString();
  if (typeof value === 'string') return value;
  if (typeof value === 'object') return JSON.stringify(value);
  return String(value);
}

function convertTemporal(value: unknown, column: OracleCapturedColumn, schema: Schema): bigint | string {
  const parsed: OracleDateTime | null = value instanceof Date
    ? oracleDateTimeFromEpochNanos(BigInt(value.getTime()) * 1_000_000n, 0)
    : typeof value === 'string' ? parseOracleDateTime(value) : null;
  if (parsed === null) throw new ConnectDataError(`Oracle timestamp value for ${column.name} is invalid`);
  if (schema.type !== 'int64') return oracleZonedTimestamp(parsed);
  const epochNanos = oracleEpochNanos(parsed);
  if (schema.name === 'io.debezium.time.Timestamp') return floorDivide(epochNanos, 1_000_000n);
  if (schema.name === 'io.debezium.time.MicroTimestamp') return floorDivide(epochNanos, 1_000n);
  // An int64 of nanoseconds only reaches from 1677 to 2262, while Oracle dates run from 4712 BC to 9999.
  return epochNanos < MIN_INT64 ? MIN_INT64 : epochNanos > MAX_INT64 ? MAX_INT64 : epochNanos;
}

function floorDivide(value: bigint, divisor: bigint): bigint {
  const quotient = value / divisor;
  return value < 0n && value % divisor !== 0n ? quotient - 1n : quotient;
}

function floatingPoint(value: unknown, fieldName: string): number {
  if (typeof value === 'number') return value;
  if (typeof value === 'string') {
    const text = value.trim();
    if (/^nan$/i.test(text)) return Number.NaN;
    const infinity = /^([+-]?)inf(?:inity)?$/i.exec(text);
    if (infinity !== null) return infinity[1] === '-' ? Number.NEGATIVE_INFINITY : Number.POSITIVE_INFINITY;
    const number = Number(text);
    if (text.length > 0 && Number.isFinite(number)) return number;
  }
  throw new ConnectDataError(`Oracle floating-point value for ${fieldName} is invalid`);
}

function isOracleNumericType(typeName: string): boolean {
  return ['NUMBER', 'FLOAT', 'DECIMAL', 'DEC'].includes(oracleBaseTypeName(typeName));
}

function numericString(value: unknown, fieldName: string): string {
  if (typeof value === 'string') return plainDecimal(value);
  if ((typeof value === 'number' && Number.isFinite(value)) || typeof value === 'bigint') return String(value);
  throw new ConnectDataError(`Oracle numeric value for ${fieldName} is invalid`);
}

function oracleIntervalMicroseconds(value: unknown, column: OracleCapturedColumn): bigint {
  const field = (name: string): bigint => intervalInteger(value, name, column.name);
  let microseconds: bigint;
  if (oracleBaseTypeName(column.typeName) === 'INTERVAL YEAR TO MONTH') {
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
  return microseconds < MIN_INT64 ? MIN_INT64 : microseconds > MAX_INT64 ? MAX_INT64 : microseconds;
}

function oracleIntervalString(value: unknown, column: OracleCapturedColumn): string {
  const field = (name: string): bigint => intervalInteger(value, name, column.name);
  if (oracleBaseTypeName(column.typeName) === 'INTERVAL YEAR TO MONTH') {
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
  if (typeof value === 'string') return scaleValue(decimalParts(value), 0);
  throw new ConnectDataError(`Oracle integer value for ${fieldName} is invalid`);
}

/** Parses an Oracle number, which may start with its decimal point (`-.5`) or carry an exponent. */
function decimalParts(value: string): { readonly unscaled: bigint; readonly scale: number } {
  const match = /^([+-]?)(\d*)(?:\.(\d*))?(?:[eE]([+-]?\d+))?$/.exec(value.trim());
  const digits = `${match?.[2] ?? ''}${match?.[3] ?? ''}`;
  if (match === null || digits.length === 0) throw new ConnectDataError(`Oracle decimal value ${value} is invalid`);
  const exponent = Number(match[4] ?? 0);
  if (!Number.isSafeInteger(exponent)) throw new ConnectDataError(`Oracle decimal exponent in ${value} is invalid`);
  const scale = (match[3] ?? '').length - exponent;
  const magnitude = scale < 0 ? BigInt(digits) * 10n ** BigInt(-scale) : BigInt(digits);
  return { unscaled: match[1] === '-' ? -magnitude : magnitude, scale: Math.max(scale, 0) };
}

/** Writes a number without an exponent and without a bare leading decimal point. */
export function plainDecimal(value: string): string {
  const { unscaled, scale } = decimalParts(value);
  const digits = (unscaled < 0n ? -unscaled : unscaled).toString().padStart(scale + 1, '0');
  const point = digits.length - scale;
  return `${unscaled < 0n ? '-' : ''}${digits.slice(0, point)}${scale === 0 ? '' : `.${digits.slice(point)}`}`;
}

function scaleValue(parts: { readonly unscaled: bigint; readonly scale: number }, scale: number): bigint {
  if (parts.scale > scale) {
    const divisor = 10n ** BigInt(parts.scale - scale);
    if (parts.unscaled % divisor !== 0n) throw new ConnectDataError(`Oracle decimal value cannot be represented at scale ${scale}`);
    return parts.unscaled / divisor;
  }
  return parts.unscaled * 10n ** BigInt(scale - parts.scale);
}

function sameValue(left: unknown, right: unknown): boolean {
  if (left instanceof Struct && right instanceof Struct) {
    return left.schema.fields.every((field) => sameValue(left.get(field.name), right.get(field.name)));
  }
  if (left instanceof Uint8Array && right instanceof Uint8Array) return Buffer.compare(left, right) === 0;
  return Object.is(left, right);
}

const MIN_INT64 = -(1n << 63n);
const MAX_INT64 = (1n << 63n) - 1n;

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
  let timestamp = value === null ? Date.now() : Number.NaN;
  if (typeof value === 'string') {
    const parsed = parseOracleDateTime(value);
    if (parsed !== null) timestamp = Number(floorDivide(oracleEpochNanos(parsed), 1_000_000n));
  } else if (value !== null) {
    timestamp = new Date(value).getTime();
  }
  if (!Number.isSafeInteger(timestamp)) throw new ConnectDataError('Oracle event timestamp is invalid');
  return timestamp;
}

function nullableEventTimestamp(value: Date | string | null): number | null {
  return value === null ? null : eventTimestamp(value);
}

function offsetFor(position: OracleRecordPositionData, snapshot?: 'true' | 'last' | 'incremental'): SourceOffset {
  return oracleOffsetFor(position, snapshot);
}
