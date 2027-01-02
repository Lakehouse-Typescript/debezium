/// <reference lib="esnext.disposable" preserve="true" />
import { optionalDependency } from '../core/optional-dependency.js';
import type { MongoClient, AnyBulkWriteOperation, Document } from 'mongodb';
import { ConfigDefinition, ConfigValidators, ConfigValidationError, type ConfigFieldError } from '../config/configuration.js';
import { ConnectDataError, RetriableConnectError, Schema, Struct } from '../connect/data.js';
import { Envelope } from '../connect/envelope.js';
import type {
  ConnectorConfig,
  ConnectorConfigError,
  ConnectorContext,
  SinkConnector,
  SinkTask,
  SinkTaskContext,
} from '../connect/index.js';
import type { SinkRecord } from '../connect/sink-record.js';
import { ConfigurationError } from '../core/errors.js';
import { DEBEZIUM_VERSION } from '../core/version.js';

const optionalMongodb = optionalDependency<typeof import('mongodb')>('mongodb');

type MongoPrimaryKeyMode = 'none' | 'kafka' | 'record_key' | 'record_value' | 'record_header';

interface FieldSelector {
  readonly topic: RegExp | null;
  readonly field: RegExp;
}

export interface MongoDbSinkConnectorOptions {
  readonly createClient?: (connectionString: string) => MongoClient;
  readonly collectionNamingStrategy?: (record: SinkRecord, format: string, source: unknown) => string | null;
  readonly columnNamingStrategy?: (fieldName: string) => string;
}

interface NormalizedMongoSinkOptions {
  readonly connectionString: string;
  readonly database: string;
  readonly collectionNameFormat: string;
  readonly bufferMode: 'deduplication' | 'passthrough';
  readonly primaryKeyMode: MongoPrimaryKeyMode;
  readonly primaryKeyFields: readonly string[];
  readonly deleteEnabled: boolean;
  readonly truncateEnabled: boolean;
  readonly batchSize: number;
  readonly fieldIncludeList: readonly FieldSelector[];
  readonly fieldExcludeList: readonly FieldSelector[];
  readonly resolveCollectionName: ((record: SinkRecord, format: string, source: unknown) => string | null) | undefined;
  readonly resolveColumnName: ((fieldName: string) => string) | undefined;
  readonly cloudEventsSchemaNamePattern: RegExp;
}

export const mongoDbSinkConfigDefinition = new ConfigDefinition([
  {
    name: 'mongodb.connection.string',
    type: 'string',
    required: true,
    validator: ConfigValidators.nonEmptyString,
    importance: 'high',
    documentation: 'MongoDB connection string used by the sink.',
  },
  {
    name: 'sink.database',
    type: 'string',
    required: true,
    validator: ConfigValidators.nonEmptyString,
    importance: 'high',
    documentation: 'MongoDB database receiving the change events.',
  },
  {
    name: 'collection.name.format',
    type: 'string',
    defaultValue: '$' + '{topic}',
    importance: 'medium',
    documentation: 'Collection name format. The topic placeholder replaces dots with underscores and source fields are available from Debezium envelopes.',
  },
  {
    name: 'table.name.format',
    type: 'string',
    importance: 'low',
    documentation: 'Legacy alias for collection.name.format.',
  },
  {
    name: 'collection.naming.strategy',
    type: 'class',
    defaultValue: 'io.debezium.sink.naming.DefaultCollectionNamingStrategy',
    importance: 'low',
    documentation: 'Collection naming strategy class name for configuration compatibility.',
  },
  {
    name: 'column.naming.strategy',
    type: 'class',
    defaultValue: 'io.debezium.sink.naming.DefaultColumnNamingStrategy',
    importance: 'low',
    documentation: 'Column naming strategy class name for configuration compatibility.',
  },
  {
    name: 'primary.key.mode',
    type: 'string',
    defaultValue: 'record_key',
    allowedValues: ['none', 'kafka', 'record_key', 'record_value', 'record_header'],
    importance: 'high',
    documentation: 'Select the fields used to identify MongoDB documents.',
  },
  {
    name: 'primary.key.fields',
    type: 'string',
    defaultValue: '',
    importance: 'low',
    documentation: 'Comma-separated field names selected as document identity fields.',
  },
  {
    name: 'delete.enabled',
    type: 'boolean',
    defaultValue: false,
    importance: 'medium',
    documentation: 'Apply delete events and keyed tombstones to MongoDB.',
  },
  {
    name: 'truncate.enabled',
    type: 'boolean',
    defaultValue: false,
    importance: 'low',
    documentation: 'Apply Debezium truncate events to the matching collection.',
  },
  {
    name: 'batch.size',
    type: 'int',
    defaultValue: 500,
    validator: ConfigValidators.range({ min: 1 }),
    importance: 'low',
    documentation: 'Maximum records grouped into one MongoDB bulk write.',
  },
  {
    name: 'buffer.mode',
    type: 'string',
    defaultValue: 'deduplication',
    allowedValues: ['deduplication', 'passthrough'],
    importance: 'medium',
    documentation: 'Select last-write-wins deduplication or ordered event passthrough.',
  },
  {
    name: 'field.include.list',
    type: 'list',
    importance: 'medium',
    documentation: 'Regular expressions selecting value fields in topic:field form.',
  },
  {
    name: 'field.exclude.list',
    type: 'list',
    importance: 'medium',
    documentation: 'Regular expressions excluding value fields in topic:field form.',
  },
  {
    name: 'cloud.events.schema.name.pattern',
    type: 'string',
    defaultValue: 'io.debezium.*.CloudEvents.Envelope',
    importance: 'low',
    documentation: 'Schema name pattern identifying structured CloudEvents envelopes.',
  },
], { componentName: 'MongoDB sink connector' });

export class MongoDbSinkConnector implements SinkConnector {
  private readonly clientFactory: (connectionString: string) => MongoClient;
  private readonly constructionOptions: MongoDbSinkConnectorOptions;
  private startedConfig: ConnectorConfig | null = null;
  private normalized: NormalizedMongoSinkOptions | null = null;
  private stopped = false;

  constructor(options: MongoDbSinkConnectorOptions = {}) {
    this.constructionOptions = options;
    this.clientFactory = options.createClient ?? ((connectionString) => new optionalMongodb.MongoClient(connectionString));
  }

  version(): string {
    return DEBEZIUM_VERSION;
  }

  configDefinition(): ConfigDefinition {
    return mongoDbSinkConfigDefinition;
  }

  validate(config: ConnectorConfig): readonly ConnectorConfigError[] {
    try {
      normalizeMongoSinkOptions(config, this.constructionOptions);
      return Object.freeze([]);
    } catch (error) {
      if (error instanceof ConfigValidationError) {
        return Object.freeze(error.errors.map(toConnectorConfigError));
      }
      const message = error instanceof Error ? error.message : String(error);
      return Object.freeze([Object.freeze({ name: 'mongodb.connection.string', message })]);
    }
  }

  start(config: ConnectorConfig, _context: ConnectorContext): void {
    if (this.stopped) throw new ConnectDataError('MongoDB sink connector is stopped');
    if (this.startedConfig !== null) throw new ConnectDataError('MongoDB sink connector can only start once');
    this.normalized = normalizeMongoSinkOptions(config, this.constructionOptions);
    this.startedConfig = Object.freeze({ ...config });
  }

  taskFactory(): { create(): SinkTask } {
    return {
      create: () => {
        const options = this.normalized;
        if (options === null) throw new ConnectDataError('MongoDB sink connector has not started');
        return new MongoDbSinkTask(options, this.clientFactory);
      },
    };
  }

  taskConfigs(maxTasks: number): readonly ConnectorConfig[] {
    if (!Number.isSafeInteger(maxTasks) || maxTasks < 1) {
      throw new ConnectDataError('maxTasks must be a positive safe integer');
    }
    if (this.startedConfig === null) throw new ConnectDataError('MongoDB sink connector has not started');
    return Object.freeze(Array.from({ length: maxTasks }, () => Object.freeze({ ...this.startedConfig })));
  }

  stop(): void {
    this.stopped = true;
    this.normalized = null;
    this.startedConfig = null;
  }

  [Symbol.dispose](): void {
    this.stop();
  }
}

class MongoDbSinkTask implements SinkTask {
  private client: MongoClient | null = null;
  private readonly pending: SinkRecord[] = [];
  private started = false;
  private stopped = false;

  constructor(
    private readonly options: NormalizedMongoSinkOptions,
    private readonly clientFactory: (connectionString: string) => MongoClient,
  ) {}

  async start(_config: ConnectorConfig, _context: SinkTaskContext): Promise<void> {
    if (this.started) throw new ConnectDataError('MongoDB sink task can only start once');
    if (this.stopped) throw new ConnectDataError('MongoDB sink task is stopped');
    this.started = true;
    const client = this.clientFactory(this.options.connectionString);
    try {
      await client.connect();
      this.client = client;
    } catch (error) {
      await client.close().catch(() => undefined);
      this.started = false;
      throw error;
    }
  }

  async put(records: readonly SinkRecord[]): Promise<void> {
    const client = this.requireClient();
    const accepted = this.pending.length;
    for (const record of records) this.pending.push(record);
    const { batchSize } = this.options;
    let written = 0;
    try {
      while (this.pending.length - written >= batchSize) {
        const batch = this.pending.slice(written, written + batchSize);
        await this.writeBatch(client, batch);
        written += batch.length;
      }
    } catch (error) {
      // The worker delivers the records of this call again, but not those that an earlier call accepted.
      this.pending.length = Math.max(0, accepted - written);
      throw error;
    }
    // Move the unfinished tail once instead of shifting the poll after every write.
    if (written > 0) {
      this.pending.copyWithin(0, written);
      this.pending.length -= written;
    }
  }

  async flush(): Promise<void> {
    if (this.pending.length === 0) return;
    const client = this.requireClient();
    const batch = this.pending.slice();
    await this.writeBatch(client, batch);
    this.pending.splice(0, batch.length);
  }

  async preCommit(offsets: Parameters<NonNullable<SinkTask['preCommit']>>[0]): Promise<typeof offsets> {
    await this.flush();
    return offsets;
  }

  async stop(): Promise<void> {
    if (this.stopped) return;
    this.stopped = true;
    const client = this.client;
    this.client = null;
    let writeError: unknown;
    try {
      if (client !== null && this.pending.length > 0) {
        await this.writeBatch(client, this.pending);
        this.pending.length = 0;
      }
    } catch (error) {
      writeError = error;
    }
    if (client !== null) await client.close();
    if (writeError !== undefined) throw writeError;
  }

  private async writeBatch(client: MongoClient, records: readonly SinkRecord[]): Promise<void> {
    try {
      const database = client.db(this.options.database);
      const operationsByCollection = new Map<string, AnyBulkWriteOperation<Document>[]>();
      const deduplicatedByCollection = new Map<string, Map<string, AnyBulkWriteOperation<Document>>>();
      for (const record of records) {
        const change = resolveMongoChange(record, this.options);
        if (change === null) continue;
        const collection = database.collection<Document>(change.collection);
        if (change.operation === 'truncate') {
          await collection.deleteMany({});
          operationsByCollection.set(change.collection, []);
          deduplicatedByCollection.set(change.collection, new Map());
        } else if (change.operation === 'delete') {
          appendOperation(
            change,
            { deleteOne: { filter: change.filter } },
            operationsByCollection,
            deduplicatedByCollection,
            this.options.bufferMode,
          );
        } else {
          appendOperation(
            change,
            {
              replaceOne: {
                filter: change.filter,
                replacement: change.document,
                upsert: true,
              },
            },
            operationsByCollection,
            deduplicatedByCollection,
            this.options.bufferMode,
          );
        }
      }
      if (this.options.bufferMode === 'deduplication') {
        for (const [name, operations] of deduplicatedByCollection) {
          operationsByCollection.set(name, [...operations.values()]);
        }
      }
      for (const [name, operations] of operationsByCollection) {
        if (operations.length > 0) await database.collection<Document>(name).bulkWrite(operations, { ordered: true });
      }
    } catch (error) {
      if (error instanceof RetriableConnectError) throw error;
      if (isRetryableMongoWriteError(error)) {
        throw new RetriableConnectError('MongoDB sink write can be retried', { cause: error });
      }
      throw error;
    }
  }

  private requireClient(): MongoClient {
    if (!this.started) throw new ConnectDataError('MongoDB sink task has not started');
    if (this.stopped) throw new ConnectDataError('MongoDB sink task is stopped');
    if (this.client === null) throw new ConnectDataError('MongoDB sink client is unavailable');
    return this.client;
  }
}

type MongoChange =
  | { readonly collection: string; readonly operation: 'truncate' }
  | { readonly collection: string; readonly operation: 'delete'; readonly filter: Document }
  | { readonly collection: string; readonly operation: 'write'; readonly filter: Document; readonly document: Document };

function resolveMongoChange(record: SinkRecord, options: NormalizedMongoSinkOptions): MongoChange | null {
  if (record.valueSchema?.name?.includes('SchemaChangeValue') === true) return null;
  const { value, schema } = unwrapCloudEvent(record.value, record.valueSchema, options.cloudEventsSchemaNamePattern);
  if (value !== null && schema === null) {
    throw new ConnectDataError('MongoDB sink records require a value schema');
  }
  const envelope = schema !== null && (Envelope.isEnvelopeSchema(schema) ||
    (schema.field('before') !== undefined && schema.field('after') !== undefined && schema.field('source') !== undefined));
  const opValue = envelope ? readField(value, schema, 'op') : null;
  const operation = typeof opValue === 'string' ? opValue : null;
  const isTombstone = value === null;
  const isDelete = operation === 'd' || (operation === null && value === null);
  const isTruncate = operation === 't';
  const source = envelope ? readField(value, schema, 'source') : null;
  const collection = collectionName(record, options, source);
  if (collection === null) return null;
  if (isTruncate) return options.truncateEnabled ? Object.freeze({ collection, operation: 'truncate' }) : null;

  const before = operation === null ? value : readField(value, schema, 'before');
  const after = operation === null ? value : readField(value, schema, 'after');
  if (isDelete ? !options.deleteEnabled || (isTombstone && options.primaryKeyMode !== 'record_key')
    : after === null || after === undefined) return null;
  const keyFields = keyDocument(record, options, isDelete ? before : after);
  if (isDelete) {
    return Object.freeze({
      collection,
      operation: 'delete',
      filter: Object.freeze({ _id: idFromFields(keyFields, undefined, options.resolveColumnName) }),
    });
  }
  const afterDocument = asDocument(
    after,
    operation === null ? schema ?? undefined : schemaForField(schema, 'after'),
  );
  const keyNames = new Set(Object.keys(keyFields));
  const fields: [string, unknown][] = [['_id', idFromFields(keyFields, afterDocument._id, options.resolveColumnName)]];
  for (const [name, member] of Object.entries(afterDocument)) {
    if (name === '_id' || keyNames.has(name)) {
      if (name === '_id' && !keyNames.has(name) && keyNames.size === 0) fields.push([name, member]);
      continue;
    }
    if (!isFieldIncluded(record.topic, name, options)) continue;
    fields.push([options.resolveColumnName?.(name) ?? name, member]);
  }
  const document: Document = Object.fromEntries(fields);
  return Object.freeze({
    collection,
    operation: 'write',
    filter: Object.freeze({ _id: document['_id'] }),
    document: Object.freeze(document),
  });
}

function keyDocument(
  record: SinkRecord,
  options: NormalizedMongoSinkOptions,
  payload: unknown,
): Document {
  let document: Document;
  switch (options.primaryKeyMode) {
    case 'none':
      return {};
    case 'kafka':
      document = {
        __connect_topic: record.topic,
        __connect_partition: record.kafkaPartition,
        __connect_offset: optionalMongodb.Long.fromBigInt(record.kafkaOffset),
      };
      break;
    case 'record_key':
      if (record.keySchema === null) throw new ConnectDataError("primary.key.mode 'record_key' requires a key schema");
      if (record.keySchema.type !== 'struct') {
        if (options.primaryKeyFields.length !== 1) {
          throw new ConnectDataError('A primitive record key requires exactly one primary.key.fields entry');
        }
        document = { [options.primaryKeyFields[0]!]: convertValue(record.key, record.keySchema) };
      } else {
        document = asDocument(record.key, record.keySchema, options.primaryKeyFields);
      }
      break;
    case 'record_value':
      if (payload === null || payload === undefined) throw new ConnectDataError("primary.key.mode 'record_value' requires a non-null value");
      document = asDocument(payload, record.valueSchema ?? undefined, options.primaryKeyFields);
      break;
    case 'record_header':
      if (record.headers.length === 0) throw new ConnectDataError("primary.key.mode 'record_header' requires record headers");
      document = {};
      for (const header of record.headers) {
        if (options.primaryKeyFields.length > 0 && !options.primaryKeyFields.includes(header.key)) continue;
        document[header.key] = convertValue(header.value, header.schema ?? undefined);
      }
      break;
  }
  return document;
}

function idFromFields(
  fields: Readonly<Record<string, unknown>>,
  fallback?: unknown,
  resolveColumnName?: (fieldName: string) => string,
): unknown {
  const names = Object.keys(fields);
  if (names.length === 0) return fallback ?? new optionalMongodb.ObjectId();
  if (names.length === 1 && names[0] === '_id') return fields['_id'];
  const id: Document = {};
  for (const name of names) id[resolveColumnName?.(name) ?? name] = fields[name];
  return Object.freeze(id);
}

function asDocument(value: unknown, schema?: Schema, allowedFields: readonly string[] = []): Document {
  // fromEntries also keeps a field named __proto__, which an assignment would lose.
  const document = (entries: Iterable<readonly [unknown, unknown]>, schemaOf: (name: string) => Schema | undefined): Document =>
    Object.fromEntries([...entries]
      .filter((entry): entry is readonly [string, unknown] => typeof entry[0] === 'string' &&
        (allowedFields.length === 0 || allowedFields.includes(entry[0])))
      .map(([name, member]) => [name, convertValue(member, schemaOf(name))]));
  if (value instanceof Struct) return document(value.entries(), (name) => value.schema.field(name)?.schema);
  if (value instanceof Map) return document(value, () => schema?.type === 'map' ? schema.valueSchema : undefined);
  if (value instanceof Uint8Array) {
    const decoded = optionalMongodb.BSON.deserialize(Buffer.from(value), { promoteValues: false, bsonRegExp: true });
    return asDocument(decoded, schema, allowedFields);
  }
  if (typeof value === 'string') {
    let parsed: unknown;
    try {
      parsed = parseExtendedJson(value);
    } catch (error) {
      throw new ConnectDataError('MongoDB sink string values must contain JSON objects', { cause: error });
    }
    return asDocument(parsed, schema, allowedFields);
  }
  if (!isRecord(value)) throw new ConnectDataError('MongoDB sink records must contain document values');
  return document(Object.entries(value), (name) => schema?.type === 'struct' ? schema.field(name)?.schema : undefined);
}

/** MongoDB source connectors write Extended JSON, version 1 in legacy and strict mode and version 2 otherwise. */
function parseExtendedJson(value: string): unknown {
  const { EJSON } = optionalMongodb.BSON;
  // A plain JSON number would lose the digits of a large integer and the type of a whole double such as 1.0.
  const document: unknown = JSON.parse(value, (_key: string, member: unknown, context?: { readonly source?: string }): unknown => {
    if (typeof member !== 'number') return member;
    const source = context?.source ?? '';
    if (/^-?\d+$/.test(source)) {
      return !Number.isSafeInteger(member) && BigInt.asIntN(64, BigInt(source)) === BigInt(source) ? { $numberLong: source } : member;
    }
    return Number.isInteger(member) ? { $numberDouble: source } : member;
  });
  const typed = JSON.stringify(document);
  try {
    return EJSON.parse(typed, { relaxed: false });
  } catch {
    return EJSON.parse(typed, { relaxed: false, legacy: true });
  }
}

function parseJson(value: string): unknown {
  const reviver = (_key: string, member: unknown, context?: { readonly source?: string }): unknown => {
    if (typeof member !== 'number' || Number.isSafeInteger(member) || !/^-?\d+$/.test(context?.source ?? '')) return member;
    const integer = BigInt(context!.source!);
    return BigInt.asIntN(64, integer) === integer ? optionalMongodb.Long.fromBigInt(integer) : member;
  };
  return JSON.parse(value, reviver) as unknown;
}

function convertValue(value: unknown, schema?: Schema): unknown {
  if (isBsonValue(value)) return value;
  if (value === null || value === undefined || schema === undefined) {
    if (typeof value === 'bigint') return optionalMongodb.Long.fromBigInt(value);
    if (value instanceof Struct) return asDocument(value);
    if (value instanceof Map) return asDocument(value);
    if (Array.isArray(value)) return value.map((member) => convertValue(member));
    if (isRecord(value)) return asDocument(value);
    return value;
  }
  if (schema.name === 'org.apache.kafka.connect.data.Decimal' && value instanceof Uint8Array) {
    const scale = Number(schema.parameters['scale'] ?? '0');
    return optionalMongodb.Decimal128.fromString(decimalBytesToString(value, scale));
  }
  if (schema.name === 'org.apache.kafka.connect.data.Date' && typeof value === 'number') {
    return new Date(value * 86_400_000);
  }
  if (schema.name === 'org.apache.kafka.connect.data.Time' && typeof value === 'number') {
    return new Date(value);
  }
  if (schema.name === 'org.apache.kafka.connect.data.Timestamp' && (typeof value === 'number' || typeof value === 'bigint')) {
    return new Date(Number(value));
  }
  if (schema.name === 'io.debezium.data.Json' && typeof value === 'string') {
    try {
      return parseJson(value);
    } catch {
      return value;
    }
  }
  if ((schema.type === 'float32' || schema.type === 'float64') && typeof value === 'number') return new optionalMongodb.Double(value);
  if (schema.type === 'int64' && typeof value === 'bigint') return optionalMongodb.Long.fromBigInt(value);
  if (value instanceof Struct || value instanceof Map) return asDocument(value, schema);
  if (Array.isArray(value)) return value.map((member) => convertValue(member, schema.type === 'array' ? schema.valueSchema : undefined));
  if (value instanceof Uint8Array) return Buffer.from(value);
  if (isRecord(value)) return asDocument(value, schema);
  return value;
}

function decimalBytesToString(bytes: Uint8Array, scale: number): string {
  let unscaled = 0n;
  for (const byte of bytes) unscaled = (unscaled << 8n) | BigInt(byte);
  if (bytes.length > 0 && (bytes[0]! & 0x80) !== 0) unscaled -= 1n << BigInt(bytes.length * 8);
  const negative = unscaled < 0n;
  let digits = (negative ? -unscaled : unscaled).toString();
  if (scale > 0) {
    digits = digits.padStart(scale + 1, '0');
    digits = digits.slice(0, -scale) + '.' + digits.slice(-scale);
  } else if (scale < 0) {
    digits += 'E' + -scale;
  }
  return (negative ? '-' : '') + digits;
}

function collectionName(record: SinkRecord, options: NormalizedMongoSinkOptions, source: unknown): string | null {
  if (options.resolveCollectionName !== undefined) {
    return options.resolveCollectionName(record, options.collectionNameFormat, source);
  }
  const format = options.collectionNameFormat;
  let result = format.replaceAll('$' + '{topic}', record.topic.replaceAll('.', '_'));
  const placeholders = [...result.matchAll(/\$\{source\.([^}]+)}/g)];
  if (placeholders.length === 0) return result;
  const sourceDocument = source === undefined || source === null ? null : asDocument(source);
  if (sourceDocument === null) return null;
  for (const placeholder of placeholders) {
    const field = placeholder[1]!;
    const value = sourceDocument[field];
    if (value === undefined || value === null) return null;
    result = result.replaceAll(placeholder[0], () => String(value));
  }
  return result;
}

function unwrapCloudEvent(
  value: unknown,
  schema: Schema | null,
  cloudEventsSchemaNamePattern: RegExp,
): { readonly value: unknown; readonly schema: Schema | null } {
  if (schema?.name === undefined || !cloudEventsSchemaNamePattern.test(schema.name)) return { value, schema };
  const data = readField(value, schema, 'data');
  return { value: data, schema: schemaForField(schema, 'data') ?? null };
}

function readField(value: unknown, _schema: Schema | null | undefined, name: string): unknown {
  if (value instanceof Struct) {
    if (value.schema.field(name) === undefined) return undefined;
    return value.get(name);
  }
  if (value instanceof Map) return value.get(name);
  return isRecord(value) && Object.hasOwn(value, name) ? value[name] : undefined;
}

function schemaForField(schema: Schema | null | undefined, name: string): Schema | undefined {
  return schema?.type === 'struct' ? schema.field(name)?.schema : undefined;
}

function normalizeMongoSinkOptions(
  config: ConnectorConfig,
  constructionOptions: MongoDbSinkConnectorOptions,
): NormalizedMongoSinkOptions {
  let parsed;
  try {
    parsed = mongoDbSinkConfigDefinition.parse(config);
  } catch (error) {
    if (error instanceof ConfigValidationError) throw error;
    throw new ConfigurationError(error instanceof Error ? error.message : String(error));
  }
  const connectionString = parsed.getString('mongodb.connection.string');
  const database = parsed.getString('sink.database');
  if (connectionString === undefined || database === undefined) {
    throw new ConfigurationError('mongodb.connection.string and sink.database are required');
  }
  new optionalMongodb.MongoClient(connectionString);
  const collectionNamingStrategy = parsed.getString('collection.naming.strategy') ??
    'io.debezium.sink.naming.DefaultCollectionNamingStrategy';
  const columnNamingStrategy = parsed.getString('column.naming.strategy') ??
    'io.debezium.sink.naming.DefaultColumnNamingStrategy';
  if (collectionNamingStrategy !== 'io.debezium.sink.naming.DefaultCollectionNamingStrategy' &&
    constructionOptions.collectionNamingStrategy === undefined) {
    throw new ConfigurationError('Provide a collectionNamingStrategy callback for a custom collection.naming.strategy');
  }
  if (columnNamingStrategy !== 'io.debezium.sink.naming.DefaultColumnNamingStrategy' &&
    constructionOptions.columnNamingStrategy === undefined) {
    throw new ConfigurationError('Provide a columnNamingStrategy callback for a custom column.naming.strategy');
  }
  const primaryKeyMode = parsed.getString('primary.key.mode') ?? 'record_key';
  if (!isPrimaryKeyMode(primaryKeyMode)) throw new ConfigurationError('primary.key.mode is invalid');
  const primaryKeyFields = splitNames(parsed.getString('primary.key.fields') ?? '');
  const deleteEnabled = parsed.getBoolean('delete.enabled') ?? false;
  if (deleteEnabled && !['record_key', 'record_value', 'record_header'].includes(primaryKeyMode)) {
    throw new ConfigurationError('delete.enabled requires primary.key.mode to be record_key, record_value, or record_header');
  }
  const include = parseSelectors(parsed.getList('field.include.list') ?? [], 'field.include.list');
  const exclude = parseSelectors(parsed.getList('field.exclude.list') ?? [], 'field.exclude.list');
  if (include.length > 0 && exclude.length > 0) {
    throw new ConfigurationError('field.include.list and field.exclude.list cannot both be configured');
  }
  const collectionNameFormat = config['collection.name.format'] ?? config['table.name.format'] ??
    parsed.getString('collection.name.format') ?? '$' + '{topic}';
  const cloudEventsSchemaPattern = parsed.getString('cloud.events.schema.name.pattern') ??
    'io.debezium.*.CloudEvents.Envelope';
  let cloudEventsSchemaNamePattern: RegExp;
  try {
    cloudEventsSchemaNamePattern = new RegExp('^(?:' + cloudEventsSchemaPattern + ')$');
  } catch (error) {
    throw new ConfigurationError('cloud.events.schema.name.pattern must be a valid regular expression: ' +
      (error instanceof Error ? error.message : String(error)));
  }
  const bufferMode = parsed.getString('buffer.mode') ?? 'deduplication';
  if (bufferMode !== 'deduplication' && bufferMode !== 'passthrough') {
    throw new ConfigurationError('buffer.mode must be deduplication or passthrough');
  }
  return Object.freeze({
    connectionString,
    database,
    collectionNameFormat,
    bufferMode,
    primaryKeyMode,
    primaryKeyFields,
    deleteEnabled,
    truncateEnabled: parsed.getBoolean('truncate.enabled') ?? false,
    batchSize: parsed.getInt('batch.size') ?? 500,
    fieldIncludeList: include,
    fieldExcludeList: exclude,
    resolveCollectionName: constructionOptions.collectionNamingStrategy,
    resolveColumnName: constructionOptions.columnNamingStrategy,
    cloudEventsSchemaNamePattern,
  });
}

function splitNames(value: string): readonly string[] {
  const names = value.split(',').map((name) => name.trim()).filter(Boolean);
  return Object.freeze([...new Set(names)]);
}

function parseSelectors(values: readonly string[], name: string): readonly FieldSelector[] {
  return Object.freeze(values.map((entry) => {
    const separator = entry.indexOf(':');
    const topicPattern = separator < 0 ? null : entry.slice(0, separator).trim();
    const fieldPattern = separator < 0 ? entry.trim() : entry.slice(separator + 1).trim();
    if (fieldPattern.length === 0 || (topicPattern !== null && topicPattern.length === 0)) {
      throw new ConfigurationError(name + ' contains an empty field selector');
    }
    try {
      return Object.freeze({
        topic: topicPattern === null ? null : new RegExp('^(?:' + topicPattern + ')$'),
        field: new RegExp('^(?:' + fieldPattern + ')$'),
      });
    } catch (error) {
      throw new ConfigurationError(name + ' contains an invalid regular expression: ' +
        (error instanceof Error ? error.message : String(error)));
    }
  }));
}

function isFieldIncluded(topic: string, name: string, options: NormalizedMongoSinkOptions): boolean {
  const included = options.fieldIncludeList.length === 0 ||
    options.fieldIncludeList.some((selector) => selector.field.test(name) &&
      (selector.topic === null || selector.topic.test(topic)));
  const excluded = options.fieldExcludeList.some((selector) => selector.field.test(name) &&
    (selector.topic === null || selector.topic.test(topic)));
  return included && !excluded;
}

function isPrimaryKeyMode(value: string): value is MongoPrimaryKeyMode {
  return value === 'none' || value === 'kafka' || value === 'record_key' ||
    value === 'record_value' || value === 'record_header';
}

function isRetryableMongoWriteError(error: unknown): boolean {
  const retryableCodes = new Set([6, 7, 64, 89, 91, 134, 189, 262, 9001, 10107, 11600, 11602, 13435, 13436]);
  const retryableLabels = ['RetryableWriteError', 'RetryableError', 'SystemOverloadedError'];
  const visited = new Set<object>();
  let current: unknown = error;
  while (typeof current === 'object' && current !== null && !visited.has(current)) {
    visited.add(current);
    const candidate = current as {
      readonly name?: unknown;
      readonly code?: unknown;
      readonly cause?: unknown;
      readonly errorResponse?: unknown;
      readonly errorLabels?: unknown;
      readonly writeErrors?: unknown;
      readonly writeConcernError?: unknown;
      hasErrorLabel?: (label: string) => boolean;
    };
    if (typeof candidate.hasErrorLabel === 'function' &&
      retryableLabels.some((label) => candidate.hasErrorLabel!(label))) return true;
    if (Array.isArray(candidate.errorLabels) &&
      candidate.errorLabels.some((label) => typeof label === 'string' && retryableLabels.includes(label))) return true;
    if (typeof candidate.code === 'number' && retryableCodes.has(candidate.code)) return true;
    if (typeof candidate.name === 'string' &&
      /(?:Network|Socket|Timeout|ServerSelection|PoolCleared|Interrupted)/.test(candidate.name)) return true;

    const writeErrors = candidate.writeErrors instanceof Map
      ? [...candidate.writeErrors.values()]
      : Array.isArray(candidate.writeErrors) ? candidate.writeErrors : [];
    if (writeErrors.length > 0) {
      const codes = writeErrors.map((writeError) => isRecord(writeError) ? writeError['code'] : undefined);
      return codes.every((code) => typeof code === 'number' && retryableCodes.has(code));
    }
    if (isRecord(candidate.writeConcernError) && candidate.writeConcernError['code'] === 64) return true;
    // A bulk write wraps a network or server selection error without giving it as the cause.
    current = candidate.cause ?? candidate.errorResponse;
  }
  return false;
}

function appendOperation(
  change: Exclude<MongoChange, { readonly operation: 'truncate' }>,
  operation: AnyBulkWriteOperation<Document>,
  operationsByCollection: Map<string, AnyBulkWriteOperation<Document>[]>,
  deduplicatedByCollection: Map<string, Map<string, AnyBulkWriteOperation<Document>>>,
  bufferMode: 'deduplication' | 'passthrough',
): void {
  if (bufferMode === 'passthrough') {
    const operations = operationsByCollection.get(change.collection) ?? [];
    operations.push(operation);
    operationsByCollection.set(change.collection, operations);
    return;
  }
  const operations = deduplicatedByCollection.get(change.collection) ??
    new Map<string, AnyBulkWriteOperation<Document>>();
  const identity = Buffer.from(optionalMongodb.BSON.serialize({ _id: change.filter['_id'] })).toString('base64');
  operations.set(identity, operation);
  deduplicatedByCollection.set(change.collection, operations);
}

function toConnectorConfigError(error: ConfigFieldError): ConnectorConfigError {
  return Object.freeze({
    name: error.name,
    ...(error.value === undefined ? {} : { value: String(error.value) }),
    message: error.message,
  });
}

function isBsonValue(value: unknown): boolean {
  return value instanceof Date || value instanceof RegExp ||
    (typeof value === 'object' && value !== null && !(value instanceof Struct) && typeof (value as Document)._bsontype === 'string');
}

function isRecord(value: unknown): value is Readonly<Record<string, unknown>> {
  return typeof value === 'object' && value !== null && !Array.isArray(value) && !(value instanceof Uint8Array);
}
