/// <reference lib="esnext.disposable" preserve="true" />
import { create } from '@bufbuild/protobuf';
import { optionalDependency } from '../core/optional-dependency.js';

import type { ConnectorConfig } from '../connect/connector.js';
import { ConnectDataError, type Schema, type SchemaField, Struct } from '../connect/data.js';
import { Envelope, Operation } from '../connect/envelope.js';
import { SourceRecord } from '../connect/record.js';
import { EngineChangeEvent, type EngineFormatSelection } from '../engine/record-format.js';
import type { DebeziumServerBatchAcknowledger, DebeziumServerSink } from './debezium-server.js';

const optionalQdrantJsClientGrpc = optionalDependency<typeof import('@qdrant/js-client-grpc')>('@qdrant/js-client-grpc');

export type QdrantServerRecord = SourceRecord | EngineChangeEvent;

export type QdrantServerPointId =
  | { readonly kind: 'int64'; readonly value: bigint }
  | { readonly kind: 'uuid'; readonly value: string };

export type QdrantServerPayloadValue = string | boolean | number | bigint | null;

export interface QdrantServerPoint {
  readonly id: QdrantServerPointId;
  readonly vector: readonly number[];
  readonly payload: Readonly<Record<string, QdrantServerPayloadValue>>;
}

export interface QdrantServerClient {
  upsert(collection: string, point: QdrantServerPoint): Promise<unknown>;
  delete(collection: string, pointId: QdrantServerPointId): Promise<unknown>;
  close?(): void | Promise<void>;
}

export interface QdrantServerSinkOptions {
  readonly host?: string;
  readonly port?: number;
  readonly apiKey?: string;
  readonly https?: boolean;
  readonly timeoutMs?: number;
  readonly vectorFieldNames?: string;
  readonly fieldIncludeList?: Readonly<Record<string, string>>;
  readonly collectionNameMapper?: (destination: string) => string;
  readonly client?: QdrantServerClient;
}

const DEFAULT_HOST = 'localhost';
const DEFAULT_PORT = 6333;
const DEFAULT_TIMEOUT_MS = 300_000;
const UUID_LOGICAL_NAME = 'io.debezium.data.Uuid';
const FLOAT_VECTOR_LOGICAL_NAME = 'io.debezium.data.FloatVector';
const DOUBLE_VECTOR_LOGICAL_NAME = 'io.debezium.data.DoubleVector';

/** Maps Debezium Connect records to Qdrant point identifiers, vectors, and payload fields. */
export class QdrantMessageFactory {
  private readonly requestedVectorFieldNames = new Map<string, string>();
  private readonly fieldNamesPerCollection = new Map<string, ReadonlySet<string>>();

  constructor(vectorFieldNames?: string, fieldIncludeList: Readonly<Record<string, string>> = {}) {
    if (vectorFieldNames !== undefined) this.initializeVectorFields(vectorFieldNames);
    for (const [collection, configuredFields] of Object.entries(fieldIncludeList)) {
      const fields = configuredFields.split(',').map((name) => name.trim()).filter((name) => name.length > 0);
      if (fields.length === 0) {
        throw new ConnectDataError(`Field names for collection '${collection}' cannot be empty`);
      }
      this.fieldNamesPerCollection.set(collection, new Set(fields));
    }
  }

  toPoint(collection: string, key: unknown, value: unknown, keySchema: Schema | null): QdrantServerPoint {
    if (!(key instanceof Struct)) throw new ConnectDataError(`Qdrant key for collection '${collection}' must be a struct`);
    if (keySchema === null || keySchema.type !== 'struct' || keySchema.fields.length !== 1) {
      throw new ConnectDataError(`Key for collection '${collection}' must be a struct with exactly one field`);
    }
    if (key.schema.fields.length !== 1) {
      throw new ConnectDataError(`Key for collection '${collection}' must have exactly one field`);
    }
    const keyField = key.schema.fields[0]!;
    const keyValue = key.get<unknown>(keyField.name);
    const id = pointId(collection, keyField, keyValue);
    if (!(value instanceof Struct)) {
      throw new ConnectDataError(`Qdrant value for collection '${collection}' must be a struct`);
    }
    return {
      id,
      vector: this.toVector(collection, value),
      payload: this.toPayload(collection, keyField.name, value),
    };
  }

  pointId(collection: string, key: unknown, keySchema: Schema | null): QdrantServerPointId {
    if (!(key instanceof Struct)) throw new ConnectDataError(`Qdrant key for collection '${collection}' must be a struct`);
    if (keySchema === null || keySchema.type !== 'struct' || keySchema.fields.length !== 1) {
      throw new ConnectDataError(`Key for collection '${collection}' must be a struct with exactly one field`);
    }
    if (key.schema.fields.length !== 1) {
      throw new ConnectDataError(`Key for collection '${collection}' must have exactly one field`);
    }
    const keyField = key.schema.fields[0]!;
    return pointId(collection, keyField, key.get<unknown>(keyField.name));
  }

  private initializeVectorFields(configuration: string): void {
    if (configuration.trim().length === 0) throw new ConnectDataError('Vector field names cannot be empty');
    for (const configuredField of configuration.split(',')) {
      const parts = configuredField.trim().split(':');
      if (parts.length !== 2) throw new ConnectDataError(`Invalid vector field format: '${configuredField.trim()}'`);
      const collection = parts[0]!.trim();
      const fieldName = parts[1]!.trim();
      if (collection.length === 0 || fieldName.length === 0) {
        throw new ConnectDataError(`Invalid vector field format: '${configuredField.trim()}'`);
      }
      const previous = this.requestedVectorFieldNames.get(collection);
      if (previous !== undefined) {
        throw new ConnectDataError(`Multiple vector fields requested for collection '${collection}': '${previous}' and '${fieldName}'`);
      }
      this.requestedVectorFieldNames.set(collection, fieldName);
    }
  }

  private toVector(collection: string, payload: Struct): readonly number[] {
    const vectorField = this.getVectorField(collection, payload.schema);
    const rawVector = payload.get<unknown>(vectorField.name);
    if (!Array.isArray(rawVector) || rawVector.some((value) => typeof value !== 'number')) {
      throw new ConnectDataError(`Vector field '${vectorField.name}' in collection '${collection}' must be an array of numbers`);
    }
    return vectorField.schema.name === DOUBLE_VECTOR_LOGICAL_NAME
      ? rawVector.map((value) => Math.fround(value))
      : [...rawVector];
  }

  private toPayload(collection: string, keyFieldName: string, payload: Struct): Readonly<Record<string, QdrantServerPayloadValue>> {
    const includeFields = this.fieldNamesPerCollection.get(collection);
    const values: Record<string, QdrantServerPayloadValue> = {};
    for (const field of payload.schema.fields) {
      if (field.name === keyFieldName || isVectorField(field.schema)) continue;
      if (includeFields !== undefined && !includeFields.has(field.name)) continue;
      values[field.name] = payloadValue(collection, field, payload.get<unknown>(field.name));
    }
    return Object.freeze(values);
  }

  private getVectorField(collection: string, schema: Schema): SchemaField {
    const requestedName = this.requestedVectorFieldNames.get(collection);
    if (requestedName !== undefined) {
      const field = schema.field(requestedName);
      if (field === undefined) {
        throw new ConnectDataError(`Requested vector field '${requestedName}' not found in collection '${collection}'`);
      }
      if (!isVectorField(field.schema)) {
        throw new ConnectDataError(`Field '${requestedName}' in collection '${collection}' is not a FloatVector or DoubleVector`);
      }
      return field;
    }

    const vectorFields = schema.fields.filter((field) => isVectorField(field.schema));
    if (vectorFields.length === 0) {
      throw new ConnectDataError(`No field with logical type '${FLOAT_VECTOR_LOGICAL_NAME}' or '${DOUBLE_VECTOR_LOGICAL_NAME}' found in collection '${collection}'`);
    }
    if (vectorFields.length > 1) {
      throw new ConnectDataError(`Multiple vector fields found in collection '${collection}'`);
    }
    return vectorFields[0]!;
  }
}

/** Writes Debezium Server change events to Qdrant collections. */
export class QdrantServerSink implements DebeziumServerSink<QdrantServerRecord> {
  private readonly client: QdrantServerClient;
  private readonly messageFactory: QdrantMessageFactory;
  private readonly collectionNameMapper: (destination: string) => string;
  private started = false;
  private closed = false;

  static fromConfig(config: ConnectorConfig): QdrantServerSink {
    const prefix = 'debezium.sink.qdrant.';
    const fieldIncludeList: Record<string, string> = {};
    const includePrefix = prefix + 'field.include.list.';
    for (const [key, value] of Object.entries(config)) {
      if (key.startsWith(includePrefix)) fieldIncludeList[key.slice(includePrefix.length)] = value;
    }
    const apiKey = configString(config[prefix + 'api.key'], prefix + 'api.key');
    const vectorFieldNames = configString(config[prefix + 'vector.field.names'], prefix + 'vector.field.names', true);
    return new QdrantServerSink({
      host: configString(config[prefix + 'host'], prefix + 'host') ?? DEFAULT_HOST,
      port: configInteger(config[prefix + 'port'], DEFAULT_PORT, prefix + 'port'),
      ...(apiKey === undefined ? {} : { apiKey }),
      ...(vectorFieldNames === undefined ? {} : { vectorFieldNames }),
      fieldIncludeList,
    });
  }

  constructor(options: QdrantServerSinkOptions = {}) {
    const host = nonEmptyString(options.host ?? DEFAULT_HOST, 'host');
    const port = positiveInteger(options.port ?? DEFAULT_PORT, 'port');
    const timeoutMs = positiveInteger(options.timeoutMs ?? DEFAULT_TIMEOUT_MS, 'timeoutMs');
    this.messageFactory = new QdrantMessageFactory(options.vectorFieldNames, options.fieldIncludeList);
    this.collectionNameMapper = options.collectionNameMapper ?? ((destination) => destination);
    this.client = options.client ?? createQdrantClient({
      host,
      port,
      timeoutMs,
      ...(options.apiKey === undefined ? {} : { apiKey: options.apiKey }),
      ...(options.https === undefined ? {} : { https: options.https }),
    });
  }

  engineFormatSelection(): EngineFormatSelection {
    return { value: 'connect' };
  }

  start(): void {
    if (this.closed) throw new ConnectDataError('Qdrant server sink is closed');
    if (this.started) throw new ConnectDataError('Qdrant server sink has already started');
    this.started = true;
  }

  async writeBatch(
    records: readonly QdrantServerRecord[],
    acknowledgeRecord?: DebeziumServerBatchAcknowledger<QdrantServerRecord>,
  ): Promise<void> {
    if (this.closed) throw new ConnectDataError('Qdrant server sink is closed');
    if (!this.started) throw new ConnectDataError('Qdrant server sink has not started');

    for (const record of records) {
      const sourceRecord = sourceRecordOf(record);
      if (isSchemaChange(sourceRecord)) {
        acknowledgeRecord?.(record);
        continue;
      }
      const destination = destinationOf(record);
      const collection = this.collectionNameMapper(destination);
      if (typeof collection !== 'string' || collection.trim().length === 0) {
        throw new ConnectDataError('Qdrant collection name mapper returned an empty collection name');
      }
      const pointId = this.messageFactory.pointId(collection, sourceRecord.key, sourceRecord.keySchema);
      if (sourceRecord.value === null || sourceRecord.value === undefined) {
        await this.client.delete(collection, pointId);
        acknowledgeRecord?.(record);
        continue;
      }
      if (Envelope.isEnvelopeSchema(sourceRecord.valueSchema)) {
        const envelope = requireStruct(sourceRecord.value, `Qdrant event for collection '${collection}'`);
        const operation = envelope.get<unknown>(Envelope.FieldName.OPERATION);
        if (operation === Operation.READ || operation === Operation.CREATE || operation === Operation.UPDATE) {
          const after = envelope.get<unknown>(Envelope.FieldName.AFTER);
          const point = this.messageFactory.toPoint(collection, sourceRecord.key, after, sourceRecord.keySchema);
          await this.client.upsert(collection, point);
        } else if (operation === Operation.DELETE) {
          await this.client.delete(collection, pointId);
        }
        acknowledgeRecord?.(record);
        continue;
      }

      const point = this.messageFactory.toPoint(collection, sourceRecord.key, sourceRecord.value, sourceRecord.keySchema);
      await this.client.upsert(collection, point);
      acknowledgeRecord?.(record);
    }
  }

  supportsTombstoneEvents(): boolean {
    return true;
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    this.started = false;
    await this.client.close?.();
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }
}

function createQdrantClient(options: {
  readonly host: string;
  readonly port: number;
  readonly apiKey?: string;
  readonly https?: boolean;
  readonly timeoutMs: number;
}): QdrantServerClient {
  const grpcClient = new optionalQdrantJsClientGrpc.QdrantClient({
    host: options.host,
    port: options.port,
    timeout: options.timeoutMs,
    checkCompatibility: false,
    ...(options.apiKey === undefined ? {} : { apiKey: options.apiKey }),
    ...(options.https === undefined ? {} : { https: options.https }),
  });
  const pointsApi = grpcClient.api('points');
  return {
    async upsert(collection, point) {
      await pointsApi.upsert(create(optionalQdrantJsClientGrpc.UpsertPointsSchema, {
        collectionName: collection,
        wait: true,
        points: [toProtoPoint(point)],
      }));
    },
    async delete(collection, pointId) {
      await pointsApi.delete(create(optionalQdrantJsClientGrpc.DeletePointsSchema, {
        collectionName: collection,
        wait: true,
        points: create(optionalQdrantJsClientGrpc.PointsSelectorSchema, {
          pointsSelectorOneOf: {
            case: 'points',
            value: create(optionalQdrantJsClientGrpc.PointsIdsListSchema, { ids: [toProtoPointId(pointId)] }),
          },
        }),
      }));
    },
  };
}

function toProtoPoint(point: QdrantServerPoint) {
  const vector = [...point.vector];
  return create(optionalQdrantJsClientGrpc.PointStructSchema, {
    id: toProtoPointId(point.id),
    payload: Object.fromEntries(Object.entries(point.payload).map(([name, value]) => [name, toProtoValue(value)])),
    vectors: create(optionalQdrantJsClientGrpc.VectorsSchema, {
      vectorsOptions: {
        case: 'vector',
        value: create(optionalQdrantJsClientGrpc.VectorSchema, {
          vector: {
            case: 'dense',
            value: create(optionalQdrantJsClientGrpc.DenseVectorSchema, { data: vector }),
          },
        }),
      },
    }),
  });
}

function toProtoPointId(pointId: QdrantServerPointId) {
  return create(optionalQdrantJsClientGrpc.PointIdSchema, {
    pointIdOptions: pointId.kind === 'int64'
      ? { case: 'num', value: pointId.value }
      : { case: 'uuid', value: pointId.value },
  });
}

function toProtoValue(value: QdrantServerPayloadValue) {
  if (value === null) return create(optionalQdrantJsClientGrpc.ValueSchema, { kind: { case: 'nullValue', value: optionalQdrantJsClientGrpc.NullValue.NULL_VALUE } });
  if (typeof value === 'string') return create(optionalQdrantJsClientGrpc.ValueSchema, { kind: { case: 'stringValue', value } });
  if (typeof value === 'boolean') return create(optionalQdrantJsClientGrpc.ValueSchema, { kind: { case: 'boolValue', value } });
  if (typeof value === 'bigint') return create(optionalQdrantJsClientGrpc.ValueSchema, { kind: { case: 'integerValue', value } });
  return create(optionalQdrantJsClientGrpc.ValueSchema, { kind: { case: 'doubleValue', value } });
}

function pointId(collection: string, field: SchemaField, value: unknown): QdrantServerPointId {
  if (value === null || value === undefined) throw new ConnectDataError(`Qdrant key field '${field.name}' in collection '${collection}' cannot be null`);
  if (field.schema.type === 'int64') {
    if (typeof value === 'bigint') return { kind: 'int64', value };
    if (typeof value === 'number' && Number.isSafeInteger(value)) return { kind: 'int64', value: BigInt(value) };
  }
  if (field.schema.type === 'string' && field.schema.name === UUID_LOGICAL_NAME && typeof value === 'string' && isUuid(value)) {
    return { kind: 'uuid', value };
  }
  throw new ConnectDataError(`Only INT64 and UUID fields can be used as a key for collection '${collection}'`);
}

function payloadValue(collection: string, field: SchemaField, value: unknown): QdrantServerPayloadValue {
  if (value === null || value === undefined) return null;
  switch (field.schema.type) {
    case 'int8':
    case 'int16':
    case 'int32':
      if (typeof value === 'number' && Number.isInteger(value)) return BigInt(value);
      break;
    case 'int64':
      if (typeof value === 'bigint') return value;
      if (typeof value === 'number' && Number.isSafeInteger(value)) return BigInt(value);
      break;
    case 'float32':
      if (typeof value === 'number') return Math.fround(value);
      break;
    case 'float64':
      if (typeof value === 'number') return value;
      break;
    case 'boolean':
      if (typeof value === 'boolean') return value;
      break;
    case 'string':
      if (typeof value === 'string') return value;
      break;
  }
  throw new ConnectDataError(`Unsupported type ${field.schema.type} for field '${field.name}' in collection '${collection}'`);
}

function isVectorField(schema: Schema): boolean {
  return schema.type === 'array' && (schema.name === FLOAT_VECTOR_LOGICAL_NAME || schema.name === DOUBLE_VECTOR_LOGICAL_NAME);
}

function requireStruct(value: unknown, description: string): Struct {
  if (!(value instanceof Struct)) throw new ConnectDataError(`${description} must be a struct`);
  return value;
}

function sourceRecordOf(record: QdrantServerRecord): SourceRecord {
  return record instanceof EngineChangeEvent ? record.sourceRecord : record;
}

function destinationOf(record: QdrantServerRecord): string {
  const destination = record instanceof EngineChangeEvent ? record.destination : record.topic;
  if (destination === null || destination.length === 0) {
    throw new ConnectDataError('Qdrant output requires each source record to have a destination');
  }
  return destination;
}

function isSchemaChange(record: SourceRecord): boolean {
  return record.valueSchema?.name?.includes('SchemaChangeValue') ?? false;
}

function isUuid(value: string): boolean {
  return /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(value);
}

function configString(value: unknown, name: string, allowEmpty = false): string | undefined {
  if (value === undefined || value === null || (value === '' && !allowEmpty)) return undefined;
  if (typeof value !== 'string') throw new ConnectDataError(`${name} must be a string`);
  return value;
}

function configInteger(value: unknown, defaultValue: number, name: string): number {
  const result = value === undefined || value === null || value === '' ? defaultValue : Number(value);
  return positiveInteger(result, name);
}

function positiveInteger(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value <= 0) throw new ConnectDataError(`${name} must be a positive safe integer`);
  return value;
}

function nonEmptyString(value: string, name: string): string {
  if (value.trim().length === 0) throw new ConnectDataError(`${name} must be a non-empty string`);
  return value;
}
