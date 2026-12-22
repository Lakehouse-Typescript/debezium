import type { Pgoutput } from 'pg-logical-replication';
import { isDeepStrictEqual } from 'node:util';
import { SourceError } from '../core/errors.js';
import { jsonByteLength } from '../core/json-size.js';
import type {
  ChangeEnvelope,
  ChangeRecord,
  ChangeOperation,
  JsonObject,
  LogicalMessageEnvelope,
  PostgresSourceMetadata,
  TransactionCollectionCount,
} from '../core/types.js';
import type { NormalizedPostgresConnectorOptions } from './config.js';
import { dataCollectionId } from '../relational/topic-naming-strategy.js';
import {
  collectionName,
  commitTimeToTimestamp,
  lsnToDecimal,
  lsnToBigInt,
  normalizeLsn,
  processingTimestamp,
} from './protocol.js';
import type { EventTimestamp } from './protocol.js';
import { rowKey } from './snapshot.js';
import { createPostgresColumnMatcher, filterPostgresRow, type PostgresColumnMatcher } from './column-filter.js';
import {
  attachChangeRecordSchemaMetadata,
  createPostgresRecordSchemaMetadata,
  postgresLogicalTypeMetadata,
} from './record-schema-metadata.js';
import { createPostgresTableMatcher, type PostgresTableMatcher } from './table-filter.js';
import { createLogicalMessagePrefixMatcher } from './message-filter.js';
import {
  EMPTY_POSTGRES_TYPE_MAPPINGS,
  isUnchangedToastColumn,
  type PostgresTypeMappings,
} from './pgoutput.js';

type PgoutputMessage = Pgoutput.Message;

interface PendingTransaction {
  readonly xid: number;
  readonly id: string;
  readonly sourceTimestamp: EventTimestamp;
  readonly records: ChangeRecord[];
  readonly collectionCounts: Map<string, number>;
  bufferedBytes: number;
  totalOrder: number;
}

export interface CommittedBatch {
  readonly records: readonly ChangeRecord[];
  readonly lsn: string;
  readonly txId?: number;
  readonly bufferedBytes?: number;
}

export type PgoutputAction = CommittedBatch | null;

export class PgoutputRecordBuilder {
  private readonly options: NormalizedPostgresConnectorOptions;
  private readonly tableKeyColumns: ReadonlyMap<string, readonly string[]>;
  private readonly matchesTable: PostgresTableMatcher;
  private readonly columnMatcher: PostgresColumnMatcher;
  private readonly matchesMessagePrefix: (prefix: string) => boolean;
  private lastCommittedLsn: string | null;
  private lastHeartbeatAt = processingTimestamp().ts_ms;
  private transaction: PendingTransaction | null = null;
  private origin: string | null = null;
  private originLsn: string | null = null;

  constructor(
    options: NormalizedPostgresConnectorOptions,
    lastCommittedLsn: string | null,
    tableKeyColumns: ReadonlyMap<string, readonly string[]> = new Map(),
    private readonly typeMappings: PostgresTypeMappings = EMPTY_POSTGRES_TYPE_MAPPINGS,
  ) {
    this.options = options;
    this.lastCommittedLsn = lastCommittedLsn;
    this.tableKeyColumns = tableKeyColumns;
    const matchesCapturedTable = createPostgresTableMatcher(options.tableIncludeList, options.tableExcludeList);
    const signalTables = new Set(options.signalDataCollections.map((collection) =>
      JSON.stringify([collection.schema, collection.table])));
    this.matchesTable = (schema, table) => matchesCapturedTable(schema, table) ||
      signalTables.has(JSON.stringify([schema, table]));
    this.columnMatcher = createPostgresColumnMatcher(options.columnIncludeList, options.columnExcludeList);
    this.matchesMessagePrefix = createLogicalMessagePrefixMatcher(
      options.messagePrefixIncludeList,
      options.messagePrefixExcludeList,
    );
  }

  process(frameLsn: string, message: PgoutputMessage): PgoutputAction {
    const lsn = normalizeLsn(frameLsn);
    switch (message.tag) {
      case 'begin':
        this.begin(lsn, message);
        return null;
      case 'commit':
        return this.commit(message);
      case 'origin':
        this.origin = message.originName;
        this.originLsn = message.originLsn;
        return null;
      case 'insert':
        if (this.matchesTable(message.relation.schema, message.relation.name)) {
          this.requireTransaction().records.push(...this.insert(lsn, message));
        } else {
          this.requireTransaction();
        }
        return null;
      case 'update':
        if (this.matchesTable(message.relation.schema, message.relation.name)) {
          this.requireTransaction().records.push(...this.update(lsn, message));
        } else {
          this.requireTransaction();
        }
        return null;
      case 'delete':
        if (this.matchesTable(message.relation.schema, message.relation.name)) {
          this.requireTransaction().records.push(...this.delete(lsn, message));
        } else {
          this.requireTransaction();
        }
        return null;
      case 'truncate':
        this.requireTransaction().records.push(...this.truncate(lsn, message));
        return null;
      case 'message':
        const messageLsn = message.messageLsn ?? lsn;
        if (message.transactional) {
          const transaction = this.requireTransaction();
          if (!this.matchesMessagePrefix(message.prefix)) return null;
          transaction.records.push(this.logicalMessage(messageLsn, message, transaction));
          return null;
        }
        if (!this.matchesMessagePrefix(message.prefix)) {
          return { records: [], lsn: normalizeLsn(messageLsn) };
        }
        return {
          records: [this.logicalMessage(messageLsn, message, null)],
          lsn: normalizeLsn(messageLsn),
        };
      case 'relation':
      case 'type':
        return null;
      default:
        return assertNever(message);
    }
  }

  acknowledgeCommitted(lsn: string): void {
    this.lastCommittedLsn = normalizeLsn(lsn);
  }

  private begin(lsn: string, message: Pgoutput.MessageBegin): void {
    if (this.transaction !== null) throw new SourceError('Received a PostgreSQL BEGIN before the previous transaction committed');
    this.origin = null;
    this.originLsn = null;
    const xid = message.xid >>> 0;
    const transaction: PendingTransaction = {
      xid,
      id: transactionId(xid, message.commitLsn ?? lsn),
      sourceTimestamp: commitTimeToTimestamp(message.commitTime),
      records: [],
      collectionCounts: new Map(),
      bufferedBytes: 0,
      totalOrder: 0,
    };
    this.transaction = transaction;
    if (this.options.provideTransactionMetadata) {
      const record: ChangeRecord = {
        topic: this.options.topicNamingStrategy.transactionTopic(),
        key: { id: transaction.id },
        value: {
          status: 'BEGIN',
          id: transaction.id,
          ts_ms: transaction.sourceTimestamp.ts_ms,
          event_count: null,
          data_collections: null,
        },
      };
      this.addBufferedRecord(transaction, record);
      transaction.records.push(record);
    }
  }

  private commit(message: Pgoutput.MessageCommit): CommittedBatch {
    const transaction = this.requireTransaction();
    const position = message.commitEndLsn ?? message.commitLsn;
    if (position === null) throw new SourceError('PostgreSQL COMMIT message does not include an LSN');
    const lsn = normalizeLsn(position);
    if (this.options.provideTransactionMetadata) {
      const sourceTimestamp = commitTimeToTimestamp(message.commitTime);
      const dataCollections: TransactionCollectionCount[] = [...transaction.collectionCounts]
        .sort(([left], [right]) => left < right ? -1 : left > right ? 1 : 0)
        .map(([data_collection, event_count]) => ({ data_collection, event_count }));
      const record: ChangeRecord = {
        topic: this.options.topicNamingStrategy.transactionTopic(),
        key: { id: transaction.id },
        value: {
          status: 'END',
          id: transaction.id,
          ts_ms: sourceTimestamp.ts_ms,
          event_count: transaction.totalOrder,
          data_collections: dataCollections,
        },
      };
      this.addBufferedRecord(transaction, record);
      transaction.records.push(record);
    }
    if (this.options.heartbeatIntervalMs > 0) {
      const heartbeatTimestamp = processingTimestamp();
      if (heartbeatTimestamp.ts_ms - this.lastHeartbeatAt >= this.options.heartbeatIntervalMs) {
        const heartbeat: ChangeRecord = {
          topic: this.options.topicNamingStrategy.heartbeatTopic(),
          key: { serverName: this.options.topicPrefix },
          value: { ts_ms: heartbeatTimestamp.ts_ms },
        };
        this.addBufferedRecord(transaction, heartbeat);
        transaction.records.push(heartbeat);
        this.lastHeartbeatAt = heartbeatTimestamp.ts_ms;
      }
    }
    this.transaction = null;
    this.origin = null;
    this.originLsn = null;
    return { records: transaction.records, lsn, txId: transaction.xid, bufferedBytes: transaction.bufferedBytes };
  }

  private insert(lsn: string, message: Pgoutput.MessageInsert): ChangeRecord[] {
    const key = rowKeyIfAvailable(message.new, this.keyColumnsFor(message.relation));
    return [this.changeRecord(
      'c',
      null,
      message.new,
      message.relation,
      key,
      lsn,
    )];
  }

  private update(lsn: string, message: Pgoutput.MessageUpdate): ChangeRecord[] {
    const keyColumns = this.keyColumnsFor(message.relation);
    const newKeyFromAfter = rowKeyIfAvailable(message.new, keyColumns);
    const oldKey = message.old === null
      ? (message.key === null ? null : rowKeyIfAvailable(message.key, keyColumns) ?? newKeyFromAfter)
      : rowKeyIfAvailable(message.old, keyColumns);
    const newKey = newKeyFromAfter ?? oldKey;
    if (oldKey !== null && newKey !== null && !sameKey(oldKey, newKey)) {
      const deleteHeaders = { '__debezium.newkey': newKey };
      const createHeaders = { '__debezium.oldkey': oldKey };
      const before = message.old ?? oldKey;
      return [
        this.changeRecord('d', before, null, message.relation, oldKey, lsn, deleteHeaders),
        ...(this.options.tombstonesOnDelete
          ? [this.tombstone(message.relation, oldKey, deleteHeaders)]
          : []),
        this.changeRecord('c', null, message.new, message.relation, newKey, lsn, createHeaders),
      ];
    }
    if (this.options.skipMessagesWithoutChange &&
      message.relation.replicaIdentity === 'full' && message.old !== null &&
      sameIncludedValues(message.old, message.new, message.relation, this.columnMatcher)) {
      return [];
    }
    return [this.changeRecord(
      'u',
      message.old ?? message.key,
      message.new,
      message.relation,
      newKey,
      lsn,
    )];
  }

  private delete(lsn: string, message: Pgoutput.MessageDelete): ChangeRecord[] {
    const keyColumns = this.keyColumnsFor(message.relation);
    const key = message.old === null
      ? (message.key === null ? null : rowKeyIfAvailable(message.key, keyColumns))
      : rowKeyIfAvailable(message.old, keyColumns);
    const before = message.old ?? key;
    return [
      this.changeRecord('d', before, null, message.relation, key, lsn),
      ...(this.options.tombstonesOnDelete ? [this.tombstone(message.relation, key)] : []),
    ];
  }

  private truncate(lsn: string, message: Pgoutput.MessageTruncate): ChangeRecord[] {
    return message.relations.filter((relation) => this.matchesTable(relation.schema, relation.name)).map((relation) => this.changeRecord(
      't',
      null,
      null,
      relation,
      null,
      lsn,
    ));
  }

  private logicalMessage(
    frameLsn: string,
    message: Pgoutput.MessageMessage,
    transaction: PendingTransaction | null,
  ): ChangeRecord {
    const sourceTimestamp = transaction?.sourceTimestamp ?? processingTimestamp();
    const processedTimestamp = processingTimestamp();
    const lsn = normalizeLsn(frameLsn);
    const dataCollection = 'LOGICAL_DECODING_MESSAGE';
    const value: LogicalMessageEnvelope = {
      op: 'm',
      ts_ms: processedTimestamp.ts_ms,
      ts_us: processedTimestamp.ts_us,
      ts_ns: processedTimestamp.ts_ns,
      source: this.sourceMetadata(undefined, undefined, lsn, sourceTimestamp, transaction, transaction !== null),
      ...(this.options.provideTransactionMetadata
        ? {
          transaction: transaction === null
            ? null
            : this.transactionReference(transaction, dataCollection),
        }
        : {}),
      message: { prefix: message.prefix, content: Buffer.from(message.content).toString('base64') },
    };
    const record: ChangeRecord = {
      topic: this.options.topicNamingStrategy.topicFor('message'),
      key: { prefix: message.prefix },
      value,
    };
    if (transaction !== null) this.countRecord(transaction, dataCollection, record);
    return record;
  }

  private changeRecord(
    op: ChangeOperation,
    before: JsonObject | null,
    after: JsonObject | null,
    relation: Pgoutput.MessageRelation,
    key: JsonObject | null,
    lsn: string,
    headers?: Readonly<Record<string, unknown>>,
  ): ChangeRecord {
    const transaction = this.requireTransaction();
    const processedTimestamp = processingTimestamp();
    const source = this.sourceMetadata(
      relation.schema,
      relation.name,
      lsn,
      transaction.sourceTimestamp,
      transaction,
    );
    const value: ChangeEnvelope = {
      before: filterPostgresRow(before, relation.schema, relation.name, this.columnMatcher),
      after: filterPostgresRow(after, relation.schema, relation.name, this.columnMatcher),
      source,
      op,
      ts_ms: processedTimestamp.ts_ms,
      ts_us: processedTimestamp.ts_us,
      ts_ns: processedTimestamp.ts_ns,
      ...(this.options.provideTransactionMetadata
        ? {
          transaction: this.transactionReference(
            transaction,
            collectionName(relation.schema, relation.name),
          ),
        }
        : {}),
    };
    const collection = dataCollectionId({
      identifier: collectionName(relation.schema, relation.name),
      catalog: this.options.connection.database,
      schema: relation.schema,
      table: relation.name,
    });
    const record: ChangeRecord = {
      topic: this.options.topicNamingStrategy.dataChangeTopic(collection),
      key,
      value,
    };
    const output = attachChangeRecordSchemaMetadata(
      headers === undefined ? record : { ...record, headers },
      createPostgresRecordSchemaMetadata(
        relation.columns.map((column) => ({
          name: column.name,
          nativeType: column.typeOid,
          nativeTypeModifier: column.typeMod,
          ...postgresLogicalTypeMetadata(column.typeOid, this.typeMappings),
        })),
        this.keyColumnsFor(relation),
        relation.schema,
        relation.name,
        this.columnMatcher,
        this.typeMappings,
      ),
      collection,
    );
    this.countRecord(transaction, collectionName(relation.schema, relation.name), output);
    return output;
  }

  private tombstone(
    relation: Pgoutput.MessageRelation,
    key: JsonObject | null,
    headers?: Readonly<Record<string, unknown>>,
  ): ChangeRecord {
    const transaction = this.requireTransaction();
    const collection = dataCollectionId({
      identifier: collectionName(relation.schema, relation.name),
      catalog: this.options.connection.database,
      schema: relation.schema,
      table: relation.name,
    });
    const record: ChangeRecord = {
      topic: this.options.topicNamingStrategy.dataChangeTopic(collection),
      key,
      value: null,
    };
    const output = attachChangeRecordSchemaMetadata(
      headers === undefined ? record : { ...record, headers },
      createPostgresRecordSchemaMetadata(
        relation.columns.map((column) => ({
          name: column.name,
          nativeType: column.typeOid,
          nativeTypeModifier: column.typeMod,
          ...postgresLogicalTypeMetadata(column.typeOid, this.typeMappings),
        })),
        this.keyColumnsFor(relation),
        relation.schema,
        relation.name,
        this.columnMatcher,
        this.typeMappings,
      ),
      collection,
    );
    this.addBufferedRecord(transaction, output);
    return output;
  }

  private sourceMetadata(
    schema: string | undefined,
    table: string | undefined,
    lsn: string,
    timestamp: EventTimestamp,
    transaction: PendingTransaction | null,
    includeTransactionId = true,
  ): PostgresSourceMetadata {
    const normalizedLsn = normalizeLsn(lsn);
    return {
      version: '0.1.0',
      connector: 'postgresql',
      name: this.options.topicPrefix,
      ts_ms: timestamp.ts_ms,
      ts_us: timestamp.ts_us,
      ts_ns: timestamp.ts_ns,
      snapshot: false,
      db: this.options.connection.database,
      sequence: JSON.stringify([
        this.lastCommittedLsn === null ? null : lsnToDecimal(this.lastCommittedLsn),
        lsnToDecimal(normalizedLsn),
      ]),
      ...(schema === undefined ? {} : { schema }),
      ...(table === undefined ? {} : { table }),
      ...(includeTransactionId ? { txId: transaction?.xid ?? null } : {}),
      lsn: lsnToBigInt(normalizedLsn),
      xmin: null,
      origin: this.origin,
      origin_lsn: this.originLsn === null ? null : lsnToBigInt(this.originLsn),
    };
  }

  private transactionReference(
    transaction: PendingTransaction,
    collection: string,
  ) {
    const totalOrder = transaction.totalOrder + 1;
    const collectionOrder = (transaction.collectionCounts.get(collection) ?? 0) + 1;
    return {
      id: transaction.id,
      total_order: totalOrder,
      data_collection_order: collectionOrder,
    };
  }

  private countRecord(transaction: PendingTransaction, collection: string, record: ChangeRecord): void {
    transaction.totalOrder += 1;
    if (collection.length > 0) {
      transaction.collectionCounts.set(collection, (transaction.collectionCounts.get(collection) ?? 0) + 1);
    }
    if (transaction.totalOrder > this.options.maxTransactionEvents) {
      throw new SourceError(
        `PostgreSQL transaction ${transaction.xid} exceeded maxTransactionEvents (${this.options.maxTransactionEvents})`,
      );
    }
    this.addBufferedRecord(transaction, record);
  }

  private addBufferedRecord(transaction: PendingTransaction, record: ChangeRecord): void {
    const bytes = jsonByteLength({
      topic: record.topic,
      key: record.key,
      value: record.value,
      ...(record.headers === undefined ? {} : { headers: record.headers }),
    }) + 1;
    if (bytes > this.options.maxTransactionBytes - transaction.bufferedBytes) {
      throw new SourceError(
        `PostgreSQL transaction ${transaction.xid} exceeded maxTransactionBytes (${this.options.maxTransactionBytes})`,
      );
    }
    transaction.bufferedBytes += bytes;
  }

  private requireTransaction(): PendingTransaction {
    if (this.transaction === null) throw new SourceError('Received a PostgreSQL change outside a transaction');
    return this.transaction;
  }

  private keyColumnsFor(relation: Pgoutput.MessageRelation): readonly string[] {
    const identity = JSON.stringify([relation.schema, relation.name]);
    const configured = this.tableKeyColumns.get(identity);
    if (configured !== undefined) return configured;
    return relation.replicaIdentity === 'full' ? [] : relation.keyColumns;
  }
}

function transactionId(xid: number, lsn: string): string {
  return `${xid}:${lsnToDecimal(lsn)}`;
}

function sameKey(left: JsonObject, right: JsonObject): boolean {
  return isDeepStrictEqual(left, right);
}

function sameIncludedValues(
  before: Record<string, unknown>,
  after: Record<string, unknown>,
  relation: Pgoutput.MessageRelation,
  matcher: PostgresColumnMatcher,
): boolean {
  const beforeValues = filterPostgresRow(before as JsonObject, relation.schema, relation.name, matcher);
  const afterValues = filterPostgresRow(after as JsonObject, relation.schema, relation.name, matcher);
  if (beforeValues === null || afterValues === null) return false;
  const unchangedToastColumns = new Set(
    relation.columns
      .filter((column) => isUnchangedToastColumn(after, column.name))
      .map((column) => column.name),
  );
  return isDeepStrictEqual(
    omitColumns(beforeValues, unchangedToastColumns),
    omitColumns(afterValues, unchangedToastColumns),
  );
}

function omitColumns(row: JsonObject, omitted: ReadonlySet<string>): JsonObject {
  const result = Object.create(null) as JsonObject;
  for (const [name, value] of Object.entries(row)) {
    if (!omitted.has(name)) result[name] = value;
  }
  return result;
}

function rowKeyIfAvailable(row: JsonObject, columns: readonly string[]): JsonObject | null {
  if (columns.length === 0 || columns.some((column) => !Object.hasOwn(row, column) || row[column] === undefined)) {
    return null;
  }
  return rowKey(row, columns);
}

function assertNever(value: never): never {
  throw new SourceError(`Unsupported pgoutput message ${(value as { tag?: unknown }).tag as string}`);
}
