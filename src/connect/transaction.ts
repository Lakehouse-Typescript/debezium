import { Schema, Struct, type SchemaFieldDefinition } from './data.js';
import { eventTimestampValues, type EventTimestamp } from './timestamp.js';

export const TransactionFieldName = Object.freeze({
  ID: 'id',
  TOTAL_ORDER: 'total_order',
  DATA_COLLECTION_ORDER: 'data_collection_order',
  STATUS: 'status',
  EVENT_COUNT: 'event_count',
  DATA_COLLECTION: 'data_collection',
  DATA_COLLECTIONS: 'data_collections',
  TIMESTAMP: 'ts_ms',
} as const);

export type TransactionCount = number | bigint;

export interface TransactionContext {
  readonly transactionId: string;
  readonly totalEventCount: TransactionCount;
  readonly perDataCollectionEventCount?: ReadonlyMap<string, TransactionCount> |
    Readonly<Record<string, TransactionCount>>;
}

export interface TransactionSchemas {
  readonly block: Schema;
  readonly eventCountPerDataCollection: Schema;
  readonly key: Schema;
  readonly value: Schema;
}

export function transactionBlockSchema(): Schema {
  return Schema.struct([
    { name: TransactionFieldName.ID, schema: Schema.STRING_SCHEMA },
    { name: TransactionFieldName.TOTAL_ORDER, schema: Schema.INT64_SCHEMA },
    { name: TransactionFieldName.DATA_COLLECTION_ORDER, schema: Schema.INT64_SCHEMA },
  ], { name: 'event.block', version: 1, optional: true });
}

export function transactionEventCountPerDataCollectionSchema(): Schema {
  return Schema.struct([
    { name: TransactionFieldName.DATA_COLLECTION, schema: Schema.STRING_SCHEMA },
    { name: TransactionFieldName.EVENT_COUNT, schema: Schema.INT64_SCHEMA },
  ], { name: 'event.collection', version: 1, optional: true });
}

export function transactionSchemas(): TransactionSchemas {
  const eventCountPerDataCollection = transactionEventCountPerDataCollectionSchema();
  const optionalCollections = Schema.array(eventCountPerDataCollection, { optional: true });
  const keyFields: SchemaFieldDefinition[] = [
    { name: TransactionFieldName.ID, schema: Schema.STRING_SCHEMA },
  ];
  const valueFields: SchemaFieldDefinition[] = [
    { name: TransactionFieldName.STATUS, schema: Schema.STRING_SCHEMA },
    { name: TransactionFieldName.ID, schema: Schema.STRING_SCHEMA },
    { name: TransactionFieldName.EVENT_COUNT, schema: Schema.primitive('int64', { optional: true }) },
    { name: TransactionFieldName.DATA_COLLECTIONS, schema: optionalCollections },
    { name: TransactionFieldName.TIMESTAMP, schema: Schema.INT64_SCHEMA },
  ];

  return Object.freeze({
    block: transactionBlockSchema(),
    eventCountPerDataCollection,
    key: Schema.struct(keyFields, { name: 'io.debezium.connector.common.TransactionMetadataKey', version: 1 }),
    value: Schema.struct(valueFields, { name: 'io.debezium.connector.common.TransactionMetadataValue', version: 1 }),
  });
}

export class TransactionStructMaker {
  readonly schemas: TransactionSchemas;

  constructor(schemas: TransactionSchemas = transactionSchemas()) {
    this.schemas = schemas;
  }

  buildTransactionBlock(context: TransactionContext, dataCollectionEventOrder: TransactionCount): Struct {
    return new Struct(this.schemas.block)
      .put(TransactionFieldName.ID, context.transactionId)
      .put(TransactionFieldName.TOTAL_ORDER, context.totalEventCount)
      .put(TransactionFieldName.DATA_COLLECTION_ORDER, dataCollectionEventOrder);
  }

  buildBeginTransactionValue(context: TransactionContext, timestamp: EventTimestamp): Struct {
    return new Struct(this.schemas.value)
      .put(TransactionFieldName.STATUS, 'BEGIN')
      .put(TransactionFieldName.ID, context.transactionId)
      .put(TransactionFieldName.TIMESTAMP, eventTimestampValues(timestamp).milliseconds);
  }

  buildEndTransactionValue(context: TransactionContext, timestamp: EventTimestamp): Struct {
    const collectionCounts = [...entries(context.perDataCollectionEventCount)].map(([collection, count]) =>
      new Struct(this.schemas.eventCountPerDataCollection)
        .put(TransactionFieldName.DATA_COLLECTION, collection)
        .put(TransactionFieldName.EVENT_COUNT, count));

    return new Struct(this.schemas.value)
      .put(TransactionFieldName.STATUS, 'END')
      .put(TransactionFieldName.ID, context.transactionId)
      .put(TransactionFieldName.TIMESTAMP, eventTimestampValues(timestamp).milliseconds)
      .put(TransactionFieldName.EVENT_COUNT, context.totalEventCount)
      .put(TransactionFieldName.DATA_COLLECTIONS, collectionCounts);
  }

  buildTransactionKey(transactionId: string): Struct {
    return new Struct(this.schemas.key).put(TransactionFieldName.ID, transactionId);
  }
}

function entries(
  counts: TransactionContext['perDataCollectionEventCount'],
): readonly (readonly [string, TransactionCount])[] {
  if (counts === undefined) return [];
  return counts instanceof Map ? [...counts.entries()] : Object.entries(counts);
}
