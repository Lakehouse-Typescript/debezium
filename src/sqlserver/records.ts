import { Buffer } from 'node:buffer';
import { ConnectDataError, Schema, Struct, type SchemaFieldDefinition } from '../connect/data.js';
import { Envelope } from '../connect/envelope.js';
import { SourceRecord } from '../connect/record.js';
import { SchemaChangeRecordBuilder, type SchemaChangeColumn, type SchemaChangeTable } from '../connect/schema-change.js';
import type { SourceOffset, SourcePartition } from '../connect/connector.js';
import { TransactionStructMaker, type TransactionContext } from '../connect/transaction.js';
import type { SchemaHistoryTableSchema } from '../connect/schema-history.js';
import type { NormalizedSqlServerConnectorOptions } from './config.js';
import type { SqlServerCapturedColumn, SqlServerCapturedTable } from './connection.js';
import { Lsn } from './lsn.js';
import { TxLogPosition } from './tx-log-position.js';
import { ColumnMappers } from '../relational/column-mappers.js';
import { CustomConverterRegistry } from '../relational/custom-converters.js';
import { buildRelationalFieldSchema, convertRelationalValue } from '../relational/record-conversion.js';
import type { RelationalColumnMetadata } from '../relational/column-metadata.js';
import { augmentSourceRecordKey, dataCollectionId } from '../relational/topic-naming-strategy.js';
import { DEBEZIUM_VERSION } from '../core/version.js';
import { decimalSchema } from '../connect/decimal.js';

export interface SqlServerRecordPosition {
  readonly position: TxLogPosition;
  readonly eventSerialNo: number;
}

export interface SqlServerKeyChange {
  readonly header: '__debezium.newkey' | '__debezium.oldkey';
  readonly row: Readonly<Record<string, unknown>>;
}

export class SqlServerRecordBuilder {
  private readonly tableSchemas = new WeakMap<SqlServerCapturedTable, TableSchemas>();
  private readonly transactionMaker = new TransactionStructMaker();
  private readonly schemaChangeBuilder: SchemaChangeRecordBuilder;
  private eventSerialNo = 0;
  private lastSerialPosition: TxLogPosition | null = null;

  constructor(
    private readonly options: NormalizedSqlServerConnectorOptions,
    private readonly partition: SourcePartition,
    private readonly customConverters = new CustomConverterRegistry(),
    private readonly columnMappers = new ColumnMappers(),
  ) {
    this.schemaChangeBuilder = new SchemaChangeRecordBuilder('sqlserver', SQLSERVER_SOURCE_SCHEMA);
  }

  build(
    table: SqlServerCapturedTable,
    operation: 'r' | 'c' | 'u' | 'd',
    beforeRow: Readonly<Record<string, unknown>> | null,
    afterRow: Readonly<Record<string, unknown>> | null,
    position: TxLogPosition,
    timestamp: Date | string | null,
    snapshot?: 'true' | 'last' | 'incremental',
    eventSerialNo?: number,
    sourceOffset?: SourceOffset,
    keyChange?: SqlServerKeyChange,
  ): SourceRecord {
    const schemas = this.schemasFor(table);
    const before = beforeRow === null ? null : mapRow(schemas.row, beforeRow, table, this.customConverters, this.columnMappers);
    const after = afterRow === null ? null : mapRow(schemas.row, afterRow, table, this.customConverters, this.columnMappers);
    const keyRow = afterRow ?? beforeRow;
    const keyFor = (row: Readonly<Record<string, unknown>> | null): Struct | null => schemas.key === null || row === null
      ? null
      : mapRow(
        schemas.key,
        row,
        { ...table, columns: table.columns.filter((column) => table.primaryKey.includes(column.name)) },
        this.customConverters,
        this.columnMappers,
      );
    const key = keyFor(keyRow);
    const sourceTimestamp = eventTimestamp(timestamp);
    const serial = eventSerialNo ?? (snapshot === undefined ? this.nextEventSerial(position) : 1);
    const source = this.sourceStruct(table, position, sourceTimestamp, snapshot, eventSerialNo);
    const processedTimestamp = Date.now();
    const envelope = operation === 'r'
      ? schemas.envelope.read(after, source, processedTimestamp)
      : operation === 'c'
        ? schemas.envelope.create(after, source, processedTimestamp)
        : operation === 'u'
          ? schemas.envelope.update(before, after, source, processedTimestamp)
          : schemas.envelope.delete(before, source, processedTimestamp);
    const collection = dataCollectionId({
      identifier: `${table.database}.${table.schema}.${table.name}`,
      catalog: table.database,
      schema: table.schema,
      table: table.name,
    });
    return augmentSourceRecordKey(new SourceRecord({
      sourcePartition: this.partition,
      sourceOffset: sourceOffset ?? offsetFor(position, serial, snapshot),
      topic: schemas.topic,
      keySchema: schemas.key,
      key,
      valueSchema: schemas.envelope.schema,
      value: envelope,
      timestamp: sourceTimestamp,
      ...(keyChange === undefined
        ? {}
        : { headers: [{ key: keyChange.header, schema: schemas.key, value: keyFor(keyChange.row) }] }),
    }), this.options.topicNamingStrategy, collection);
  }

  schemaChange(
    table: SqlServerCapturedTable,
    position: TxLogPosition,
    timestamp: Date | string | null,
    snapshot: 'true' | 'last' | undefined = 'true',
    type: 'CREATE' | 'ALTER' = 'CREATE',
    sourceOffset: SourceOffset = offsetFor(position, 0, snapshot),
  ): SourceRecord {
    const sourceTimestamp = eventTimestamp(timestamp);
    const columns: SchemaChangeColumn[] = table.columns.map((column, index) => ({
      name: column.name,
      jdbcType: sqlServerJdbcType(column.typeName),
      nativeType: column.nativeType ?? null,
      typeName: column.typeName,
      typeExpression: sqlServerTypeExpression(column),
      charsetName: null,
      length: sqlServerColumnLength(column),
      scale: isSqlServerScaledType(column.typeName) ? column.scale : null,
      position: index + 1,
      optional: column.nullable,
      autoIncremented: column.identity ?? false,
      generated: column.computed,
      comment: this.options.includeSchemaComments ? column.comment ?? null : null,
      defaultValueExpression: column.defaultValueExpression ?? null,
    }));
    const schemaTable: SchemaChangeTable = {
      database: table.database,
      name: table.name,
      defaultCharsetName: null,
      primaryKeyColumnNames: [...table.primaryKey],
      columns,
      comment: this.options.includeSchemaComments ? table.comment ?? null : null,
    };
    return this.schemaChangeBuilder.create({
      topicPrefix: this.options.topicNamingStrategy.schemaChangeTopic(),
      sourcePartition: this.partition,
      sourceOffset,
      source: this.sourceStruct(table, position, sourceTimestamp, snapshot),
      databaseName: table.database,
      schemaName: table.schema,
      ddl: null,
      tableChanges: [{
        type,
        id: `${table.database}.${table.schema}.${table.name}`,
        database: table.database,
        name: table.name,
        table: schemaTable,
      }],
      timestamp: sourceTimestamp,
    });
  }

  schemaHistoryTable(table: SqlServerCapturedTable): SchemaHistoryTableSchema {
    return Object.freeze({
      defaultCharsetName: null,
      comment: table.comment ?? null,
      primaryKeyColumnNames: Object.freeze([...table.primaryKey]),
      columns: Object.freeze(table.columns.map((column, index) => Object.freeze({
        name: column.name,
        jdbcType: sqlServerJdbcType(column.typeName),
        ...(column.nativeType === undefined ? {} : { nativeType: column.nativeType }),
        typeName: column.typeName,
        typeExpression: sqlServerTypeExpression(column),
        charsetName: null,
        length: sqlServerColumnLength(column),
        scale: isSqlServerScaledType(column.typeName) ? column.scale : null,
        position: index + 1,
        optional: column.nullable,
        autoIncremented: column.identity ?? false,
        generated: column.computed,
        comment: column.comment ?? null,
        hasDefaultValue: column.defaultValueExpression != null,
        ...(column.defaultValueExpression == null ? {} : { defaultValueExpression: column.defaultValueExpression }),
      }))),
      attributes: Object.freeze([]),
    });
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

  addTransactionBlock(record: SourceRecord, context: TransactionContext, dataCollectionOrder: number): void {
    if (!(record.value instanceof Struct)) throw new ConnectDataError('SQL Server transaction metadata requires an envelope struct');
    record.value.put('transaction', this.transactionMaker.buildTransactionBlock(context, dataCollectionOrder));
  }

  transactionBoundary(
    status: 'BEGIN' | 'END',
    context: TransactionContext,
    timestamp: number,
    sourceOffset: SourceOffset,
  ): SourceRecord {
    const schemas = this.transactionMaker.schemas;
    const value = status === 'BEGIN'
      ? this.transactionMaker.buildBeginTransactionValue(context, timestamp)
      : this.transactionMaker.buildEndTransactionValue(context, timestamp);
    return new SourceRecord({
      sourcePartition: this.partition,
      sourceOffset,
      topic: this.options.topicNamingStrategy.transactionTopic(),
      keySchema: schemas.key,
      key: this.transactionMaker.buildTransactionKey(context.transactionId),
      valueSchema: schemas.value,
      value,
      timestamp,
    });
  }

  recordPosition(record: SourceRecord): SqlServerRecordPosition {
    const offset = record.sourceOffset;
    const commitLsn = Lsn.valueOf(offsetLsn(offset.commit_lsn));
    const changeLsn = Lsn.valueOf(offsetLsn(offset.change_lsn));
    const commandId = offsetNumberOrNull(offset.command_id);
    const operation = offsetNumberOrNull(offset.operation) ?? 0;
    const eventSerialNo = offsetNumberOrNull(offset.event_serial_no) ?? 0;
    return Object.freeze({
      position: TxLogPosition.valueOf(commitLsn, changeLsn, operation, commandId),
      eventSerialNo,
    });
  }

  private nextEventSerial(position: TxLogPosition): number {
    if (this.lastSerialPosition === null || this.lastSerialPosition.compareTo(position) !== 0) {
      this.eventSerialNo = 1;
    } else {
      this.eventSerialNo += 1;
    }
    this.lastSerialPosition = position;
    return this.eventSerialNo;
  }

  private schemasFor(table: SqlServerCapturedTable): TableSchemas {
    const cached = this.tableSchemas.get(table);
    if (cached !== undefined) return cached;
    const topic = this.options.topicNamingStrategy.dataChangeTopic(dataCollectionId({
      identifier: `${table.database}.${table.schema}.${table.name}`,
      catalog: table.database,
      schema: table.schema,
      table: table.name,
    }));
    const fields: SchemaFieldDefinition[] = table.columns.map((column) => ({
      name: column.name,
      schema: buildRelationalFieldSchema(
        sqlServerColumnMetadata(table, column),
        columnSchema(column),
        this.customConverters,
        this.columnMappers,
      ),
    }));
    const row = Schema.struct(fields, { name: `${topic}.Value` }).withOptional();
    const primaryKeyColumns = table.columns.filter((column) => table.primaryKey.includes(column.name));
    const key = primaryKeyColumns.length === 0
      ? null
      : Schema.struct(primaryKeyColumns.map((column) => ({
        name: column.name,
        schema: buildRelationalFieldSchema(
          sqlServerColumnMetadata(table, column),
          columnSchema(column),
          this.customConverters,
          this.columnMappers,
        ),
      })), {
        name: `${topic}.Key`,
      });
    const source = SQLSERVER_SOURCE_SCHEMA;
    const envelope = Envelope.defineSchema()
      .withRecord(row)
      .withSource(source)
      .withName(`${topic}.Envelope`)
      .build();
    const schemas = Object.freeze({ topic, row, key, source, envelope });
    this.tableSchemas.set(table, schemas);
    return schemas;
  }

  private sourceStruct(
    table: SqlServerCapturedTable,
    position: TxLogPosition,
    sourceTimestamp: number,
    snapshot?: 'true' | 'last' | 'incremental',
    eventSerialNo?: number,
  ): Struct {
    const source = new Struct(SQLSERVER_SOURCE_SCHEMA)
      .put('version', DEBEZIUM_VERSION)
      .put('connector', 'sqlserver')
      .put('name', this.options.topicPrefix)
      .put('ts_ms', BigInt(sourceTimestamp))
      .put('ts_us', BigInt(sourceTimestamp) * 1_000n)
      .put('ts_ns', BigInt(sourceTimestamp) * 1_000_000n)
      .put('snapshot', snapshot ?? 'false')
      .put('db', table.database)
      .put('schema', table.schema)
      .put('table', table.name)
      .put('change_lsn', position.inTxLsn.isAvailable() ? position.inTxLsn.toString() : null)
      .put('commit_lsn', position.commitLsn.isAvailable() ? position.commitLsn.toString() : null);
    if (eventSerialNo !== undefined) source.put('event_serial_no', BigInt(eventSerialNo));
    return source.validate();
  }
}

export function loadSqlServerOffset(offset: SourceOffset | null): TxLogPosition | null {
  if (offset === null) return null;
  if (typeof offset.commit_lsn !== 'string' && !(offset.commit_lsn instanceof Uint8Array)) return null;
  const changeLsn = typeof offset.change_lsn === 'string' || offset.change_lsn instanceof Uint8Array
    ? Lsn.valueOf(offset.change_lsn)
    : Lsn.NULL;
  const commitLsn = Lsn.valueOf(offset.commit_lsn);
  const commandId = offsetNumberOrNull(offset.command_id);
  return TxLogPosition.valueOf(commitLsn, changeLsn, offsetNumberOrNull(offset.operation) ?? 0, commandId);
}

export function offsetFor(
  position: TxLogPosition,
  eventSerialNo: number,
  snapshot?: 'true' | 'last' | 'incremental',
): SourceOffset {
  return Object.freeze({
    commit_lsn: position.commitLsn.toString(),
    change_lsn: position.inTxLsn.toString(),
    command_id: position.commandId,
    operation: position.operation,
    event_serial_no: eventSerialNo,
    ...(snapshot === undefined ? {} : {
      snapshot,
      ...(snapshot === 'last' ? { snapshot_completed: true } : {}),
    }),
  });
}

interface TableSchemas {
  readonly topic: string;
  readonly row: Schema;
  readonly key: Schema | null;
  readonly source: Schema;
  readonly envelope: Envelope;
}

function sourceInfoSchema(): Schema {
  return Schema.struct([
    { name: 'version', schema: Schema.STRING_SCHEMA },
    { name: 'connector', schema: Schema.STRING_SCHEMA },
    { name: 'name', schema: Schema.STRING_SCHEMA },
    { name: 'ts_ms', schema: Schema.primitive('int64') },
    {
      name: 'snapshot',
      schema: Schema.primitive('string', {
        name: 'io.debezium.data.Enum',
        version: 1,
        optional: true,
        defaultValue: 'false',
        parameters: { allowed: 'true,first,first_in_data_collection,last_in_data_collection,last,false,incremental' },
      }),
    },
    { name: 'db', schema: Schema.STRING_SCHEMA },
    { name: 'sequence', schema: Schema.primitive('string', { optional: true }) },
    { name: 'ts_us', schema: Schema.primitive('int64', { optional: true }) },
    { name: 'ts_ns', schema: Schema.primitive('int64', { optional: true }) },
    { name: 'schema', schema: Schema.STRING_SCHEMA },
    { name: 'table', schema: Schema.STRING_SCHEMA },
    { name: 'change_lsn', schema: Schema.primitive('string', { optional: true }) },
    { name: 'commit_lsn', schema: Schema.primitive('string', { optional: true }) },
    { name: 'event_serial_no', schema: Schema.primitive('int64', { optional: true }) },
  ], { name: 'io.debezium.connector.sqlserver.Source', version: 1 });
}

const SQLSERVER_SOURCE_SCHEMA = sourceInfoSchema();

function sqlServerJdbcType(typeName: string): number {
  switch (typeName.toLowerCase()) {
    case 'tinyint': return -6;
    case 'smallint': return 5;
    case 'int': return 4;
    case 'bigint': return -5;
    case 'bit': return -7;
    case 'real': return 7;
    case 'float': return 8;
    case 'decimal':
    case 'numeric':
    case 'money':
    case 'smallmoney': return 3;
    case 'char': return 1;
    case 'varchar': return 12;
    case 'text': return -1;
    case 'nchar': return -15;
    case 'nvarchar': return -9;
    case 'ntext': return -16;
    case 'binary':
    case 'timestamp':
    case 'rowversion': return -2;
    case 'varbinary': return -3;
    case 'image': return -4;
    case 'date': return 91;
    case 'time': return 92;
    case 'datetimeoffset': return 2014;
    case 'datetime':
    case 'datetime2':
    case 'smalldatetime': return 93;
    case 'xml': return 2009;
    default: return 1111;
  }
}

function sqlServerTypeExpression(column: SqlServerCapturedColumn): string {
  const name = column.typeName.toLowerCase();
  if (['char', 'varchar', 'binary', 'varbinary'].includes(name)) {
    return `${name}(${column.maxLength === -1 ? 'max' : column.maxLength})`;
  }
  if (['nchar', 'nvarchar'].includes(name)) {
    return `${name}(${column.maxLength === -1 ? 'max' : Math.trunc(column.maxLength / 2)})`;
  }
  if (name === 'decimal' || name === 'numeric') return `${name}(${column.precision},${column.scale})`;
  return name;
}

function sqlServerColumnLength(column: SqlServerCapturedColumn): number | null {
  const name = column.typeName.toLowerCase();
  if (['char', 'varchar', 'binary', 'varbinary'].includes(name)) {
    return column.maxLength < 0 ? null : column.maxLength;
  }
  if (['nchar', 'nvarchar'].includes(name)) {
    return column.maxLength < 0 ? null : Math.trunc(column.maxLength / 2);
  }
  return isSqlServerScaledType(name) ? column.precision : null;
}

function sqlServerColumnMetadata(table: SqlServerCapturedTable, column: SqlServerCapturedColumn): RelationalColumnMetadata {
  const jdbcType = sqlServerJdbcType(column.typeName);
  const defaultValueExpression = column.defaultValueExpression ?? null;
  return Object.freeze({
    name: column.name,
    dataCollection: `${table.database}.${table.schema}.${table.name}`,
    jdbcType,
    nativeType: column.nativeType ?? jdbcType,
    typeName: column.typeName,
    typeExpression: sqlServerTypeExpression(column),
    length: sqlServerColumnLength(column),
    scale: isSqlServerScaledType(column.typeName) ? column.scale : null,
    optional: column.nullable || column.computed || unavailableFromCdc(column),
    hasDefaultValue: defaultValueExpression !== null,
    defaultValue: defaultValueExpression,
    charsetName: null,
    comment: column.comment ?? null,
  });
}

function isSqlServerScaledType(typeName: string): boolean {
  return ['decimal', 'numeric', 'money', 'smallmoney', 'time', 'datetime2', 'datetimeoffset'].includes(typeName.toLowerCase());
}

function columnSchema(column: SqlServerCapturedColumn): Schema {
  const optional = column.nullable || column.computed || unavailableFromCdc(column);
  switch (column.typeName) {
    case 'tinyint':
    case 'smallint':
      return Schema.primitive('int16', { optional });
    case 'int':
      return Schema.primitive('int32', { optional });
    case 'bigint':
      return Schema.primitive('int64', { optional });
    case 'bit':
      return Schema.primitive('boolean', { optional });
    case 'real':
      return Schema.primitive('float32', { optional });
    case 'float':
      return Schema.primitive('float64', { optional });
    case 'decimal':
    case 'numeric':
    case 'money':
    case 'smallmoney': {
      const scale = column.typeName === 'money' || column.typeName === 'smallmoney' ? 4 : column.scale;
      return decimalSchema(scale, { optional, precision: column.precision });
    }
    case 'date':
      return Schema.primitive('int32', { name: 'io.debezium.time.Date', version: 1, optional });
    case 'time':
      if (column.scale <= 3) return Schema.primitive('int32', { name: 'io.debezium.time.Time', version: 1, optional });
      return Schema.primitive('int64', {
        name: column.scale <= 6 ? 'io.debezium.time.MicroTime' : 'io.debezium.time.NanoTime',
        version: 1,
        optional,
      });
    case 'datetime':
    case 'smalldatetime':
      return Schema.primitive('int64', { name: 'io.debezium.time.Timestamp', version: 1, optional });
    case 'datetime2':
      return Schema.primitive('int64', {
        name: column.scale <= 3
          ? 'io.debezium.time.Timestamp'
          : column.scale <= 6 ? 'io.debezium.time.MicroTimestamp' : 'io.debezium.time.NanoTimestamp',
        version: 1,
        optional,
      });
    case 'datetimeoffset':
      return Schema.primitive('string', { name: 'io.debezium.time.ZonedTimestamp', version: 1, optional });
    case 'binary':
    case 'varbinary':
    case 'image':
    case 'timestamp':
    case 'rowversion':
    case 'hierarchyid':
    case 'geometry':
    case 'geography':
      return Schema.primitive('bytes', { optional });
    case 'xml':
      return Schema.primitive('string', { name: 'io.debezium.data.Xml', version: 1, optional });
    default:
      return Schema.primitive('string', { optional });
  }
}

function unavailableFromCdc(column: SqlServerCapturedColumn): boolean {
  if (column.typeName === 'image' || column.typeName === 'text' || column.typeName === 'ntext') return true;
  return column.maxLength === -1 &&
    (column.typeName === 'varchar' || column.typeName === 'nvarchar' || column.typeName === 'varbinary');
}

function mapRow(
  schema: Schema,
  row: Readonly<Record<string, unknown>>,
  table: SqlServerCapturedTable,
  customConverters: CustomConverterRegistry,
  columnMappers: ColumnMappers,
): Struct {
  const struct = new Struct(schema);
  for (const column of table.columns) {
    const field = schema.field(column.name);
    if (field === undefined) continue;
    struct.put(column.name, convertRelationalValue(
      sqlServerColumnMetadata(table, column),
      row[column.name],
      field.schema,
      customConverters,
      columnMappers,
      (value, outputSchema) => convertValue(value, column, outputSchema),
    ));
  }
  return struct.validate();
}

function convertValue(value: unknown, column: SqlServerCapturedColumn, schema: Schema): unknown {
  switch (schema.name) {
    case 'io.debezium.time.Date':
      return epochDays(String(value));
    case 'io.debezium.time.Time':
      return Number(timeNanos(String(value)) / 1_000_000n);
    case 'io.debezium.time.MicroTime':
      return timeNanos(String(value)) / 1_000n;
    case 'io.debezium.time.NanoTime':
      return timeNanos(String(value));
    case 'io.debezium.time.Timestamp':
      return scaledTimestamp(String(value), 3);
    case 'io.debezium.time.MicroTimestamp':
      return scaledTimestamp(String(value), 6);
    case 'io.debezium.time.NanoTimestamp':
      return clampToInt64(scaledTimestamp(String(value), 9));
    case 'io.debezium.time.ZonedTimestamp':
      return String(value).replace(' ', 'T');
    case 'org.apache.kafka.connect.data.Decimal':
      return decimalBytes(String(value), Number(schema.parameters.scale ?? column.scale));
  }
  if (schema.type === 'boolean') {
    if (value === true || value === 1 || value === 1n || value === '1') return true;
    if (value === false || value === 0 || value === 0n || value === '0') return false;
    throw new ConnectDataError(`SQL Server bit value for ${column.name} is invalid`);
  }
  if (schema.type === 'int16' || schema.type === 'int32') {
    const number = typeof value === 'number' ? value : Number(value);
    if (!Number.isSafeInteger(number)) throw new ConnectDataError(`SQL Server integer value for ${column.name} is not exact`);
    return number;
  }
  if (schema.type === 'int64') return toBigInt(value, column.name);
  if (schema.type === 'float32' || schema.type === 'float64') {
    const number = typeof value === 'number' ? value : Number(value);
    if (!Number.isFinite(number)) throw new ConnectDataError(`SQL Server floating-point value for ${column.name} is invalid`);
    return number;
  }
  if (schema.type === 'bytes') {
    if (value instanceof Uint8Array) return Buffer.from(value);
    throw new ConnectDataError(`SQL Server binary value for ${column.name} is not a byte array`);
  }
  return typeof value === 'string' ? value : String(value);
}

function epochDays(value: string): number {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(value)) throw new ConnectDataError(`Invalid SQL Server date value ${value}`);
  const milliseconds = Date.parse(`${value}T00:00:00.000Z`);
  if (!Number.isFinite(milliseconds)) throw new ConnectDataError(`Invalid SQL Server date value ${value}`);
  return Math.floor(milliseconds / 86_400_000);
}

function timeNanos(value: string): bigint {
  const match = /^(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,7}))?$/.exec(value);
  if (match === null) throw new ConnectDataError(`Invalid SQL Server time value ${value}`);
  const [hours, minutes, seconds] = match.slice(1, 4).map(Number);
  return BigInt(hours! * 3_600 + minutes! * 60 + seconds!) * 1_000_000_000n + BigInt((match[4] ?? '').padEnd(9, '0'));
}

function scaledTimestamp(value: string, digits: number): bigint {
  const match = /^(\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2}:\d{2})(?:\.(\d{1,7}))?$/.exec(value);
  if (match === null) throw new ConnectDataError(`Invalid SQL Server timestamp value ${value}`);
  const milliseconds = Date.parse(`${match[1]}T${match[2]}.000Z`);
  if (!Number.isFinite(milliseconds)) throw new ConnectDataError(`Invalid SQL Server timestamp value ${value}`);
  const fraction = BigInt((match[3] ?? '').slice(0, digits).padEnd(digits, '0'));
  return BigInt(milliseconds / 1_000) * 10n ** BigInt(digits) + fraction;
}

/** datetime2(7) reaches from year 1 to 9999, but int64 nanoseconds only from 1677 to 2262. */
function clampToInt64(value: bigint): bigint {
  const maximum = 2n ** 63n - 1n;
  const minimum = -(2n ** 63n);
  return value > maximum ? maximum : value < minimum ? minimum : value;
}

function decimalBytes(value: string, scale: number): Buffer {
  const match = /^([+-]?)(\d+)(?:\.(\d*))?$/.exec(value.trim());
  if (match === null) throw new ConnectDataError(`Invalid SQL Server decimal value ${value}`);
  const fraction = match[3] ?? '';
  if (fraction.length > scale && /[1-9]/.test(fraction.slice(scale))) {
    throw new ConnectDataError(`SQL Server decimal value exceeds its declared scale ${scale}`);
  }
  const magnitude = BigInt(match[2] + fraction.slice(0, scale).padEnd(scale, '0'));
  const signed = match[1] === '-' ? -magnitude : magnitude;
  if (signed === 0n) return Buffer.from([0]);
  let length = 1;
  if (signed > 0n) while (signed >= (1n << BigInt(length * 8 - 1))) length++;
  else while (signed < -(1n << BigInt(length * 8 - 1))) length++;
  let encoded = signed < 0n ? (1n << BigInt(length * 8)) + signed : signed;
  const output = Buffer.alloc(length);
  for (let index = length - 1; index >= 0; index--) {
    output[index] = Number(encoded & 0xffn);
    encoded >>= 8n;
  }
  return output;
}

function toBigInt(value: unknown, columnName: string): bigint {
  if (typeof value === 'bigint') return value;
  if (typeof value === 'number') {
    if (!Number.isSafeInteger(value)) throw new ConnectDataError(`SQL Server BIGINT value for ${columnName} is not exact`);
    return BigInt(value);
  }
  if (typeof value === 'string' && /^[-+]?\d+$/.test(value)) return BigInt(value);
  throw new ConnectDataError(`SQL Server BIGINT value for ${columnName} is invalid`);
}

function eventTimestamp(value: Date | string | null): number {
  const timestamp = value instanceof Date ? value.getTime() : value === null ? Date.now() : Date.parse(value);
  if (!Number.isSafeInteger(timestamp)) throw new ConnectDataError('SQL Server CDC event timestamp is invalid');
  return timestamp;
}

function offsetLsn(value: unknown): string | Uint8Array | null {
  return typeof value === 'string' || value instanceof Uint8Array ? value : null;
}

function offsetNumberOrNull(value: unknown): number | null {
  if (typeof value === 'number') return Number.isSafeInteger(value) ? value : null;
  if (typeof value === 'bigint' && value >= BigInt(Number.MIN_SAFE_INTEGER) && value <= BigInt(Number.MAX_SAFE_INTEGER)) {
    return Number(value);
  }
  if (typeof value === 'string' && /^[-+]?\d+$/.test(value)) {
    const parsed = Number(value);
    return Number.isSafeInteger(parsed) ? parsed : null;
  }
  return null;
}
