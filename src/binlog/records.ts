import { isDeepStrictEqual } from 'node:util';
import type { SourceOffset, SourcePartition } from '../connect/connector.js';
import { ConnectDataError, Schema, SchemaBuilder, Struct, type SchemaFieldDefinition } from '../connect/data.js';
import { Envelope } from '../connect/envelope.js';
import { SourceRecord, type RecordHeader } from '../connect/record.js';
import { SchemaChangeRecordBuilder, type SchemaChangeColumn, type SchemaChangeTable, type SchemaChangeTableEntry } from '../connect/schema-change.js';
import { TransactionStructMaker, type TransactionContext } from '../connect/transaction.js';
import { DEBEZIUM_VERSION } from '../core/version.js';
import type { ColumnMappers } from '../relational/column-mappers.js';
import type { RelationalColumnMetadata } from '../relational/column-metadata.js';
import type { CustomConverterRegistry } from '../relational/custom-converters.js';
import { resolveMessageKeyColumns } from '../relational/message-key-columns.js';
import { buildRelationalFieldSchema, resolveRelationalConversion } from '../relational/record-conversion.js';
import { augmentSourceRecordKey, dataCollectionId, type DataCollectionId } from '../relational/topic-naming-strategy.js';
import { binlogColumnType } from './columns.js';
import { matchesAny, type BinlogConnectorFlavor, type NormalizedBinlogOptions } from './options.js';
import { mysqlNativeType } from './table-schema.js';

export type BinlogRow = Readonly<Record<string, unknown>>;
export type BinlogOperation = 'r' | 'c' | 'u' | 'd';
export type SnapshotMarker = 'true' | 'first' | 'first_in_data_collection' | 'last_in_data_collection' | 'last' | 'incremental';

export interface BinlogEventPosition {
  readonly filename: string;
  readonly position: number;
  /** Milliseconds since the epoch at which the server made the change. */
  readonly timestamp: number;
  readonly gtid: string | null;
  readonly thread?: number | null;
  readonly snapshot?: SnapshotMarker;
}

interface ColumnPlan {
  readonly name: string;
  readonly schema: Schema;
  readonly convert: (value: unknown) => unknown;
}

/** Everything needed to turn the rows of one table definition into records. */
export interface BinlogTableContext {
  readonly table: SchemaChangeTable;
  readonly keyColumns: readonly string[];
  readonly topic: string;
  readonly collection: DataCollectionId;
  readonly columns: readonly ColumnPlan[];
  readonly keyPlans: readonly ColumnPlan[];
  /** Every column of the table by name, including the ones left out of row values. */
  readonly plans: ReadonlyMap<string, ColumnPlan>;
  readonly rowSchema: Schema;
  readonly keySchema: Schema | null;
  readonly envelope: Envelope;
}

const heartbeatKeySchema = Schema.struct([
  { name: 'serverName', schema: Schema.STRING_SCHEMA },
], { name: 'io.debezium.connector.common.ServerNameKey', version: 1 });
const heartbeatValueSchema = Schema.struct([
  { name: 'ts_ms', schema: Schema.INT64_SCHEMA },
], { name: 'io.debezium.connector.common.Heartbeat', version: 1 });

export class BinlogRecordFactory {
  readonly partition: SourcePartition;
  private readonly sourceSchema: Schema;
  private readonly schemaChanges: SchemaChangeRecordBuilder;
  private readonly transactions = new TransactionStructMaker();
  private readonly contexts = new WeakMap<SchemaChangeTable, BinlogTableContext>();

  constructor(
    private readonly options: NormalizedBinlogOptions,
    private readonly customConverters: CustomConverterRegistry,
    private readonly columnMappers: ColumnMappers,
    private readonly serverId: number,
  ) {
    this.partition = Object.freeze({ server: options.topicPrefix });
    this.sourceSchema = sourceInfoSchema(options.flavor);
    this.schemaChanges = new SchemaChangeRecordBuilder(options.flavor, this.sourceSchema);
  }

  /** Prepares a table definition; a changed table has a new definition object and so gets a new context. */
  context(table: SchemaChangeTable): BinlogTableContext {
    let context = this.contexts.get(table);
    if (context === undefined) {
      context = this.createContext(table);
      this.contexts.set(table, context);
    }
    return context;
  }

  private createContext(table: SchemaChangeTable): BinlogTableContext {
    const identifier = `${table.database}.${table.name}`;
    const collection = dataCollectionId({ identifier, catalog: table.database, table: table.name });
    const topic = this.options.topicNamingStrategy.dataChangeTopic(collection);
    const names = table.columns.map((column) => column.name);
    const keyColumns = resolveMessageKeyColumns(
      this.options.messageKeyColumns,
      [identifier, `${this.options.topicPrefix}.${identifier}`],
      names,
    ) ?? table.primaryKeyColumnNames;
    const plans = new Map(table.columns.map((column) => [column.name, this.columnPlan(identifier, column)]));
    const columns = [...plans.values()].filter((column) => this.capturesColumn(identifier, column.name));
    const keyPlans = keyColumns.map((name) => {
      const key = plans.get(name);
      if (key === undefined) throw new ConnectDataError(`Key column ${name} does not exist in ${identifier}`);
      return key;
    });
    const rowSchema = Schema.struct(columns.map(fieldDefinition), { name: `${topic}.Value` }).withOptional();
    return Object.freeze({
      table,
      keyColumns,
      topic,
      collection,
      columns,
      keyPlans,
      plans,
      rowSchema,
      keySchema: keyPlans.length === 0 ? null : Schema.struct(keyPlans.map(fieldDefinition), { name: `${topic}.Key` }),
      envelope: Envelope.defineSchema()
        .withRecord(rowSchema)
        .withSource(this.sourceSchema)
        .withName(`${topic}.Envelope`)
        .build(),
    });
  }

  private capturesColumn(identifier: string, column: string): boolean {
    const name = `${identifier}.${column}`;
    return (this.options.columnInclude === null || matchesAny(this.options.columnInclude, name)) &&
      (this.options.columnExclude === null || !matchesAny(this.options.columnExclude, name));
  }

  private columnPlan(dataCollection: string, column: SchemaChangeColumn): ColumnPlan {
    const metadata: RelationalColumnMetadata = Object.freeze({
      name: column.name,
      dataCollection,
      jdbcType: column.jdbcType,
      nativeType: column.nativeType ?? mysqlNativeType(column.typeName),
      typeName: column.typeName,
      typeExpression: column.typeExpression ?? column.typeName,
      length: column.length ?? null,
      scale: column.scale ?? null,
      optional: column.optional ?? true,
      hasDefaultValue: column.defaultValueExpression != null,
      defaultValue: column.defaultValueExpression ?? null,
      charsetName: column.charsetName ?? null,
      comment: column.comment ?? null,
    });
    const type = binlogColumnType(column, this.options);
    const schema = buildRelationalFieldSchema(metadata, type.schema, this.customConverters, this.columnMappers);
    const conversion = resolveRelationalConversion(metadata, this.customConverters, this.columnMappers);
    return {
      name: column.name,
      schema,
      convert: (value) => conversion(value, schema, type.convert),
    };
  }

  /** Builds the records of one row change: a changed key becomes a delete and a create, as in Debezium. */
  rowChange(
    context: BinlogTableContext,
    operation: BinlogOperation,
    before: BinlogRow | null,
    after: BinlogRow | null,
    position: BinlogEventPosition,
    row: number,
    offset: SourceOffset,
  ): readonly SourceRecord[] {
    const beforeRow = before === null ? null : rowStruct(context.rowSchema, context.columns, before);
    const afterRow = after === null ? null : rowStruct(context.rowSchema, context.columns, after);
    const source = (): Struct => this.source(position, context.table.database, context.table.name, row);
    const key = this.key(context, after ?? before);
    if (operation === 'u' && context.keySchema !== null) {
      const oldKey = this.key(context, before);
      if (oldKey !== null && key !== null && !sameKey(context.keyPlans, oldKey, key)) {
        return [
          ...this.deleted(context, oldKey, beforeRow, source(), offset, [
            { key: '__debezium.newkey', schema: context.keySchema, value: key },
          ]),
          this.record(context, key, context.envelope.create(afterRow, source(), Date.now()), offset, [
            { key: '__debezium.oldkey', schema: context.keySchema, value: oldKey },
          ]),
        ];
      }
    }
    switch (operation) {
      case 'd': return this.deleted(context, key, beforeRow, source(), offset, []);
      case 'r': return [this.record(context, key, context.envelope.read(afterRow, source(), Date.now()), offset)];
      case 'c': return [this.record(context, key, context.envelope.create(afterRow, source(), Date.now()), offset)];
      case 'u': return [this.record(context, key, context.envelope.update(beforeRow, afterRow, source(), Date.now()), offset)];
    }
  }

  /** Converts the named columns of a row, so that values from queries and from the binlog can be compared. */
  convertedValues(context: BinlogTableContext, columns: readonly string[], row: BinlogRow): readonly unknown[] {
    return columns.map((name) => context.plans.get(name)?.convert(row[name]) ?? null);
  }

  truncated(context: BinlogTableContext, position: BinlogEventPosition, offset: SourceOffset): SourceRecord {
    const source = this.source(position, context.table.database, context.table.name, 0);
    return this.record(context, null, context.envelope.truncate(source, Date.now()), offset);
  }

  private deleted(
    context: BinlogTableContext,
    key: Struct | null,
    before: Struct | null,
    source: Struct,
    offset: SourceOffset,
    headers: readonly RecordHeader[],
  ): readonly SourceRecord[] {
    const record = this.record(context, key, context.envelope.delete(before, source, Date.now()), offset, headers);
    if (!this.options.tombstonesOnDelete) return [record];
    return [record, new SourceRecord({
      sourcePartition: this.partition,
      sourceOffset: offset,
      topic: record.topic,
      kafkaPartition: record.kafkaPartition,
      keySchema: record.keySchema,
      key: record.key,
      valueSchema: null,
      value: null,
      timestamp: record.timestamp,
      headers: record.headers,
    })];
  }

  private record(
    context: BinlogTableContext,
    key: Struct | null,
    value: Struct,
    offset: SourceOffset,
    headers: readonly RecordHeader[] = [],
  ): SourceRecord {
    return augmentSourceRecordKey(new SourceRecord({
      sourcePartition: this.partition,
      sourceOffset: offset,
      topic: context.topic,
      keySchema: key === null ? null : context.keySchema,
      key,
      valueSchema: context.envelope.schema,
      value,
      timestamp: Date.now(),
      headers,
    }), this.options.topicNamingStrategy, context.collection);
  }

  private key(context: BinlogTableContext, row: BinlogRow | null): Struct | null {
    return context.keySchema === null || row === null ? null : rowStruct(context.keySchema, context.keyPlans, row);
  }

  private source(position: BinlogEventPosition, database: string, table: string | null, row: number): Struct {
    const timestamp = BigInt(position.timestamp);
    return new Struct(this.sourceSchema)
      .put('version', DEBEZIUM_VERSION)
      .put('connector', this.options.flavor)
      .put('name', this.options.topicPrefix)
      .put('ts_ms', timestamp)
      .put('ts_us', timestamp * 1_000n)
      .put('ts_ns', timestamp * 1_000_000n)
      .put('snapshot', position.snapshot ?? 'false')
      .put('db', database)
      .put('table', table)
      .put('server_id', BigInt(this.serverId))
      .put('gtid', position.gtid)
      .put('file', position.filename)
      .put('pos', BigInt(position.position))
      .put('row', row)
      .put('thread', position.thread == null ? null : BigInt(position.thread));
  }

  schemaChange(
    position: BinlogEventPosition,
    database: string,
    ddl: string | null,
    tableChanges: readonly SchemaChangeTableEntry[],
    offset: SourceOffset,
  ): SourceRecord {
    const source = this.source(position, database, tableChanges.length === 1 ? tableChanges[0]!.name : null, 0);
    if (ddl !== null) source.put('query', ddl);
    return this.schemaChanges.create({
      topicPrefix: this.options.topicNamingStrategy.schemaChangeTopic(),
      sourcePartition: this.partition,
      sourceOffset: offset,
      source,
      databaseName: database,
      schemaName: null,
      ddl,
      tableChanges,
      timestamp: Date.now(),
    });
  }

  heartbeat(offset: SourceOffset): SourceRecord {
    const now = Date.now();
    return new SourceRecord({
      sourcePartition: this.partition,
      sourceOffset: offset,
      topic: this.options.topicNamingStrategy.heartbeatTopic(),
      keySchema: heartbeatKeySchema,
      key: new Struct(heartbeatKeySchema).put('serverName', this.options.topicPrefix),
      valueSchema: heartbeatValueSchema,
      value: new Struct(heartbeatValueSchema).put('ts_ms', BigInt(now)),
      timestamp: now,
    });
  }

  transactionBoundary(status: 'BEGIN' | 'END', context: TransactionContext, timestamp: number, offset: SourceOffset): SourceRecord {
    const schemas = this.transactions.schemas;
    return new SourceRecord({
      sourcePartition: this.partition,
      sourceOffset: offset,
      topic: this.options.topicNamingStrategy.transactionTopic(),
      keySchema: schemas.key,
      key: this.transactions.buildTransactionKey(context.transactionId),
      valueSchema: schemas.value,
      value: status === 'BEGIN'
        ? this.transactions.buildBeginTransactionValue(context, timestamp)
        : this.transactions.buildEndTransactionValue(context, timestamp),
      timestamp,
    });
  }

  transactionBlock(context: TransactionContext, collectionOrder: number): Struct {
    return this.transactions.buildTransactionBlock(context, collectionOrder);
  }
}

function sameKey(columns: readonly ColumnPlan[], left: Struct, right: Struct): boolean {
  return columns.every(({ name }) => isDeepStrictEqual(left.get(name), right.get(name)));
}

function fieldDefinition(plan: ColumnPlan): SchemaFieldDefinition {
  return { name: plan.name, schema: plan.schema };
}

function rowStruct(schema: Schema, columns: readonly ColumnPlan[], row: BinlogRow): Struct {
  const struct = new Struct(schema);
  for (const column of columns) {
    let value: unknown;
    try {
      value = column.convert(row[column.name]);
    } catch (error) {
      throw new ConnectDataError(`Could not convert column ${column.name} of ${schema.name}`, { cause: error });
    }
    struct.put(column.name, value);
  }
  return struct.validate();
}

export function sourceInfoSchema(flavor: BinlogConnectorFlavor): Schema {
  const optionalString = Schema.primitive('string', { optional: true });
  const optionalLong = Schema.primitive('int64', { optional: true });
  return Schema.struct([
    { name: 'version', schema: Schema.STRING_SCHEMA },
    { name: 'connector', schema: Schema.STRING_SCHEMA },
    { name: 'name', schema: Schema.STRING_SCHEMA },
    { name: 'ts_ms', schema: Schema.INT64_SCHEMA },
    {
      name: 'snapshot',
      schema: SchemaBuilder.from(Schema.primitive('string', { name: 'io.debezium.data.Enum', version: 1, optional: true }))
        .defaultValue('false')
        .parameter('allowed', 'true,first,first_in_data_collection,last_in_data_collection,last,false,incremental')
        .build(),
    },
    { name: 'db', schema: Schema.STRING_SCHEMA },
    { name: 'sequence', schema: optionalString },
    { name: 'ts_us', schema: optionalLong },
    { name: 'ts_ns', schema: optionalLong },
    { name: 'table', schema: optionalString },
    { name: 'server_id', schema: Schema.INT64_SCHEMA },
    { name: 'gtid', schema: optionalString },
    { name: 'file', schema: Schema.STRING_SCHEMA },
    { name: 'pos', schema: Schema.INT64_SCHEMA },
    { name: 'row', schema: Schema.INT32_SCHEMA },
    { name: 'thread', schema: optionalLong },
    { name: 'query', schema: optionalString },
  ], {
    name: 'io.debezium.connector.' + flavor + '.Source',
    version: 1,
  });
}
