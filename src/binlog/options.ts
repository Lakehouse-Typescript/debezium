import type { ConnectionOptions } from 'mysql2';
import { ConnectDataError } from '../connect/data.js';
import { preferredMySqlTls } from '../core/mysql-tls.js';
import { FileSchemaHistoryStore, MemorySchemaHistoryStore, type SchemaHistoryStore } from '../connect/schema-history.js';
import { createSnapshotterForMode, type Snapshotter, type SnapshotterProperties } from '../connect/snapshotter.js';
import type { ColumnMappers } from '../relational/column-mappers.js';
import type { CustomConverter } from '../relational/column-metadata.js';
import { CustomConverterFactoryRegistry } from '../relational/custom-converters.js';
import { parseMessageKeyColumns, type MessageKeyColumnMapping } from '../relational/message-key-columns.js';
import { assertTemporalPrecisionMode, type TemporalPrecisionMode } from '../relational/temporal-precision.js';
import { DefaultTopicNamingStrategy, type TopicNamingStrategy } from '../relational/topic-naming-strategy.js';
import type { BinlogBigintUnsignedHandlingMode, BinlogBinaryHandlingMode, BinlogDecimalHandlingMode } from './columns.js';

export type BinlogConnectorFlavor = 'mysql' | 'mariadb';
export type BinlogSkippedOperation = 'c' | 'u' | 'd' | 't';
export type BinlogSnapshotLockingMode = 'minimal' | 'extended' | 'none';

export const SYSTEM_DATABASES = new Set(['information_schema', 'mysql', 'performance_schema', 'sys']);

export interface BinlogSourceConnectorOptions {
  readonly connection: ConnectionOptions;
  /**
   * Falls back to an unencrypted connection when the server does not offer TLS. Without `connection.ssl` this is the
   * default, and `false` then connects without TLS. With `connection.ssl` it is off unless set.
   */
  readonly preferTls?: boolean;
  readonly serverId: number;
  readonly topicPrefix: string;
  readonly topicNamingStrategy?: TopicNamingStrategy;
  readonly snapshotMode?: 'initial' | 'initial_only' | 'always' | 'no_data' | 'never' | 'when_needed' | 'recovery' | 'configuration_based' | 'custom';
  readonly snapshotter?: Snapshotter;
  readonly snapshotterProperties?: SnapshotterProperties;
  readonly snapshotFetchSize?: number;
  /** Limits the initial snapshot to captured tables that match, while changes of all captured tables are streamed. */
  readonly snapshotIncludeCollectionList?: readonly string[];
  /** Queries, by `<database>.<table>`, that select the snapshot rows of a table. */
  readonly snapshotSelectStatementOverrides?: Readonly<Record<string, string>>;
  /**
   * How writes are held off while a snapshot starts: `minimal` (default) blocks them until the snapshot has its
   * position, `extended` until it is complete, and `none` never.
   */
  readonly snapshotLockingMode?: BinlogSnapshotLockingMode;
  /** Longest wait for the global read lock; defaults to 10 seconds. */
  readonly snapshotLockTimeoutMs?: number;
  readonly databaseIncludeList?: readonly string[];
  readonly databaseExcludeList?: readonly string[];
  readonly tableIncludeList?: readonly string[];
  readonly tableExcludeList?: readonly string[];
  /** Regular expressions for `<database>.<table>.<column>`; key columns always stay in the record key. */
  readonly columnIncludeList?: readonly string[];
  readonly columnExcludeList?: readonly string[];
  /** Streamed operations to leave out; defaults to truncates. */
  readonly skippedOperations?: readonly BinlogSkippedOperation[];
  readonly timePrecisionMode?: TemporalPrecisionMode;
  readonly decimalHandlingMode?: BinlogDecimalHandlingMode;
  /** `precise` (default) keeps every BIGINT UNSIGNED value; `long` loses values above 9223372036854775807. */
  readonly bigintUnsignedHandlingMode?: BinlogBigintUnsignedHandlingMode;
  readonly binaryHandlingMode?: BinlogBinaryHandlingMode;
  /** Sends a heartbeat record at this interval while streaming, so that offsets advance without captured changes. */
  readonly heartbeatIntervalMs?: number;
  /** Statement run in the source database with every heartbeat. */
  readonly heartbeatActionQuery?: string;
  readonly tombstonesOnDelete?: boolean;
  readonly includeSchemaChanges?: boolean;
  readonly includeSchemaComments?: boolean;
  readonly binlogMetadataBasedSchema?: boolean;
  readonly messageKeyColumns?: string;
  readonly provideTransactionMetadata?: boolean;
  readonly ignoreGtidOnRecovery?: boolean;
  /** Fails the connector on a transaction with more row changes; unlimited by default. */
  readonly maxTransactionEvents?: number;
  /** Batches that may wait for delivery before the connector stops reading. */
  readonly maxBufferedTransactions?: number;
  /** Records that may wait for delivery before the connector stops reading; defaults to 8192. */
  readonly maxQueueSize?: number;
  readonly reconnect?: {
    readonly initialDelayMs?: number;
    readonly maxDelayMs?: number;
    readonly maxRetries?: number;
  };
  readonly signalDataCollectionList?: readonly string[];
  readonly incrementalSnapshotChunkSize?: number;
  readonly incrementalSnapshotWatermarkingStrategy?: 'insert_insert' | 'insert_delete';
  readonly customConverters?: readonly CustomConverter[];
  readonly customConverterFactoryRegistry?: CustomConverterFactoryRegistry;
  readonly columnMappers?: ColumnMappers;
  readonly schemaHistoryStore?: SchemaHistoryStore;
  readonly schemaHistoryFilePath?: string;
  readonly schemaHistoryStoreOnlyCapturedTablesDdl?: boolean;
  readonly schemaHistoryStoreOnlyCapturedDatabasesDdl?: boolean;
}

export type MySqlSourceConnectorOptions = BinlogSourceConnectorOptions;
export type MariaDbSourceConnectorOptions = BinlogSourceConnectorOptions;

export interface NormalizedBinlogOptions {
  readonly flavor: BinlogConnectorFlavor;
  readonly connection: ConnectionOptions;
  readonly preferTls: boolean;
  readonly serverId: number;
  readonly topicPrefix: string;
  readonly topicNamingStrategy: TopicNamingStrategy;
  readonly snapshotMode: 'initial' | 'initial_only' | 'always' | 'no_data' | 'never' | 'when_needed' | 'recovery' | 'configuration_based' | 'custom';
  readonly snapshotter: Snapshotter;
  readonly snapshotFetchSize: number;
  readonly snapshotInclude: readonly RegExp[] | null;
  readonly snapshotSelectStatementOverrides: ReadonlyMap<string, string>;
  readonly snapshotLockingMode: BinlogSnapshotLockingMode;
  readonly snapshotLockTimeoutMs: number;
  readonly databaseInclude: readonly RegExp[] | null;
  readonly databaseExclude: readonly RegExp[] | null;
  readonly tableInclude: readonly RegExp[] | null;
  readonly tableExclude: readonly RegExp[] | null;
  readonly columnInclude: readonly RegExp[] | null;
  readonly columnExclude: readonly RegExp[] | null;
  readonly skippedOperations: ReadonlySet<BinlogSkippedOperation>;
  readonly timePrecisionMode: TemporalPrecisionMode;
  readonly decimalHandlingMode: BinlogDecimalHandlingMode;
  readonly bigintUnsignedHandlingMode: BinlogBigintUnsignedHandlingMode;
  readonly binaryHandlingMode: BinlogBinaryHandlingMode;
  readonly heartbeatIntervalMs: number;
  readonly heartbeatActionQuery: string | null;
  readonly tombstonesOnDelete: boolean;
  readonly includeSchemaChanges: boolean;
  readonly includeSchemaComments: boolean;
  readonly binlogMetadataBasedSchema: boolean;
  readonly messageKeyColumns: readonly MessageKeyColumnMapping[];
  readonly provideTransactionMetadata: boolean;
  readonly ignoreGtidOnRecovery: boolean;
  readonly maxTransactionEvents: number;
  readonly maxBufferedTransactions: number;
  readonly maxQueueSize: number;
  readonly reconnect: {
    readonly initialDelayMs: number;
    readonly maxDelayMs: number;
    readonly maxRetries: number;
  };
  readonly signalDataCollections: readonly BinlogSignalDataCollection[];
  readonly incrementalSnapshotChunkSize: number;
  readonly incrementalSnapshotWatermarkingStrategy: 'insert_insert' | 'insert_delete';
  readonly customConverters: readonly CustomConverter[];
  readonly customConverterFactoryRegistry: CustomConverterFactoryRegistry;
  readonly columnMappers: ColumnMappers | null;
  readonly schemaHistoryStore: SchemaHistoryStore;
  readonly schemaHistoryStoreOnlyCapturedTablesDdl: boolean;
  readonly schemaHistoryStoreOnlyCapturedDatabasesDdl: boolean;
}

export interface BinlogSignalDataCollection {
  readonly database: string;
  readonly table: string;
  readonly identifier: string;
}

export function normalizeOptions(
  flavor: BinlogConnectorFlavor,
  options: BinlogSourceConnectorOptions,
): NormalizedBinlogOptions {
  if (typeof options !== 'object' || options === null || Array.isArray(options)) {
    throw new ConnectDataError('Binlog connector options must be an object');
  }
  if (typeof options.connection !== 'object' || options.connection === null) {
    throw new ConnectDataError('Binlog connection options are required');
  }
  if (!Number.isSafeInteger(options.serverId) || options.serverId < 1 || options.serverId > 4_294_967_295) {
    throw new ConnectDataError('serverId must be an integer between 1 and 4294967295');
  }
  if (typeof options.topicPrefix !== 'string' || options.topicPrefix.trim().length === 0) {
    throw new ConnectDataError('topicPrefix must be a non-empty string');
  }
  const binlogMetadataBasedSchema = options.binlogMetadataBasedSchema ?? false;
  if (typeof binlogMetadataBasedSchema !== 'boolean') {
    throw new ConnectDataError('binlogMetadataBasedSchema must be a boolean');
  }
  if (options.messageKeyColumns !== undefined && typeof options.messageKeyColumns !== 'string') {
    throw new ConnectDataError('messageKeyColumns must be a string');
  }
  if (options.databaseIncludeList !== undefined && options.databaseExcludeList !== undefined) {
    throw new ConnectDataError('databaseIncludeList and databaseExcludeList are mutually exclusive');
  }
  if (options.tableIncludeList !== undefined && options.tableExcludeList !== undefined) {
    throw new ConnectDataError('tableIncludeList and tableExcludeList are mutually exclusive');
  }
  if (options.columnIncludeList !== undefined && options.columnExcludeList !== undefined) {
    throw new ConnectDataError('columnIncludeList and columnExcludeList are mutually exclusive');
  }
  const skippedOperations = options.skippedOperations ?? ['t'];
  if (!Array.isArray(skippedOperations) || skippedOperations.some((operation) => !['c', 'u', 'd', 't'].includes(operation))) {
    throw new ConnectDataError("skippedOperations must contain only 'c', 'u', 'd', and 't'");
  }
  const timePrecisionMode = options.timePrecisionMode ?? 'adaptive_time_microseconds';
  assertTemporalPrecisionMode(timePrecisionMode, 'timePrecisionMode');
  const decimalHandlingMode = oneOf(options.decimalHandlingMode ?? 'precise', ['precise', 'double', 'string'], 'decimalHandlingMode');
  const bigintUnsignedHandlingMode = oneOf(
    options.bigintUnsignedHandlingMode ?? 'precise',
    ['precise', 'long'],
    'bigintUnsignedHandlingMode',
  );
  const binaryHandlingMode = oneOf(
    options.binaryHandlingMode ?? 'bytes',
    ['bytes', 'base64', 'base64-url-safe', 'hex'],
    'binaryHandlingMode',
  );
  const snapshotLockingMode = oneOf(
    options.snapshotLockingMode ?? 'minimal',
    ['minimal', 'extended', 'none'],
    'snapshotLockingMode',
  );
  const snapshotLockTimeoutMs = options.snapshotLockTimeoutMs ?? 10_000;
  if (!Number.isSafeInteger(snapshotLockTimeoutMs) || snapshotLockTimeoutMs < 1) {
    throw new ConnectDataError('snapshotLockTimeoutMs must be a positive safe integer');
  }
  const heartbeatIntervalMs = options.heartbeatIntervalMs ?? 0;
  if (!Number.isSafeInteger(heartbeatIntervalMs) || heartbeatIntervalMs < 0 || heartbeatIntervalMs > 2_147_483_647) {
    throw new ConnectDataError('heartbeatIntervalMs must be an integer between 0 and 2147483647');
  }
  const heartbeatActionQuery = options.heartbeatActionQuery ?? null;
  if (heartbeatActionQuery !== null && (typeof heartbeatActionQuery !== 'string' || heartbeatActionQuery.trim().length === 0)) {
    throw new ConnectDataError('heartbeatActionQuery must be a non-empty string');
  }
  const snapshotSelectStatementOverrides = new Map(Object.entries(options.snapshotSelectStatementOverrides ?? {}));
  for (const [table, query] of snapshotSelectStatementOverrides) {
    if (typeof query !== 'string' || query.trim().length === 0) {
      throw new ConnectDataError(`snapshotSelectStatementOverrides for ${table} must contain a SELECT statement`);
    }
  }
  const snapshotMode = options.snapshotMode ?? 'initial';
  if (!['initial', 'initial_only', 'always', 'no_data', 'never', 'when_needed', 'recovery', 'configuration_based', 'custom'].includes(snapshotMode)) {
    throw new ConnectDataError(
      "snapshotMode must be 'initial', 'initial_only', 'always', 'no_data', 'never', 'when_needed', 'recovery', 'configuration_based', or 'custom'",
    );
  }
  const snapshotFetchSize = options.snapshotFetchSize ?? 1_000;
  if (!Number.isSafeInteger(snapshotFetchSize) || snapshotFetchSize < 1) {
    throw new ConnectDataError('snapshotFetchSize must be a positive safe integer');
  }
  const incrementalSnapshotChunkSize = options.incrementalSnapshotChunkSize ?? 1_024;
  if (!Number.isSafeInteger(incrementalSnapshotChunkSize) || incrementalSnapshotChunkSize < 1) {
    throw new ConnectDataError('incrementalSnapshotChunkSize must be a positive safe integer');
  }
  const incrementalSnapshotWatermarkingStrategy = options.incrementalSnapshotWatermarkingStrategy ?? 'insert_insert';
  if (incrementalSnapshotWatermarkingStrategy !== 'insert_insert' &&
    incrementalSnapshotWatermarkingStrategy !== 'insert_delete') {
    throw new ConnectDataError('incrementalSnapshotWatermarkingStrategy must be insert_insert or insert_delete');
  }
  const maxTransactionEvents = options.maxTransactionEvents ?? Number.POSITIVE_INFINITY;
  if (options.reconnect !== undefined &&
    (typeof options.reconnect !== 'object' || options.reconnect === null || Array.isArray(options.reconnect))) {
    throw new ConnectDataError('reconnect must be an object');
  }
  const reconnect = {
    initialDelayMs: options.reconnect?.initialDelayMs ?? 1000,
    maxDelayMs: options.reconnect?.maxDelayMs ?? 30_000,
    maxRetries: options.reconnect?.maxRetries ?? Number.POSITIVE_INFINITY,
  };
  if (!Number.isSafeInteger(reconnect.initialDelayMs) || reconnect.initialDelayMs < 0 ||
    !Number.isSafeInteger(reconnect.maxDelayMs) || reconnect.maxDelayMs < reconnect.initialDelayMs ||
    reconnect.maxDelayMs > 2_147_483_647 ||
    !(Number.isSafeInteger(reconnect.maxRetries) || reconnect.maxRetries === Number.POSITIVE_INFINITY) ||
    reconnect.maxRetries < 0) {
    throw new ConnectDataError('reconnect requires valid delays and a non-negative maxRetries');
  }
  const provideTransactionMetadata = options.provideTransactionMetadata ?? false;
  const includeSchemaChanges = options.includeSchemaChanges ?? true;
  const includeSchemaComments = options.includeSchemaComments ?? false;
  const maxBufferedTransactions = options.maxBufferedTransactions ?? 256;
  const maxQueueSize = options.maxQueueSize ?? 8_192;
  if (typeof provideTransactionMetadata !== 'boolean') {
    throw new ConnectDataError('provideTransactionMetadata must be a boolean');
  }
  if (typeof includeSchemaChanges !== 'boolean') {
    throw new ConnectDataError('includeSchemaChanges must be a boolean');
  }
  if (typeof includeSchemaComments !== 'boolean') {
    throw new ConnectDataError('includeSchemaComments must be a boolean');
  }
  if (options.ignoreGtidOnRecovery !== undefined && typeof options.ignoreGtidOnRecovery !== 'boolean') {
    throw new ConnectDataError('ignoreGtidOnRecovery must be a boolean');
  }
  if (maxTransactionEvents !== Number.POSITIVE_INFINITY &&
    (!Number.isSafeInteger(maxTransactionEvents) || maxTransactionEvents < 1)) {
    throw new ConnectDataError('maxTransactionEvents must be a positive safe integer');
  }
  if (!Number.isSafeInteger(maxBufferedTransactions) || maxBufferedTransactions < 1) {
    throw new ConnectDataError('maxBufferedTransactions must be a positive safe integer');
  }
  if (!Number.isSafeInteger(maxQueueSize) || maxQueueSize < 1) {
    throw new ConnectDataError('maxQueueSize must be a positive safe integer');
  }
  if (options.schemaHistoryStore !== undefined && options.schemaHistoryFilePath !== undefined) {
    throw new ConnectDataError('Configure schemaHistoryStore or schemaHistoryFilePath, not both');
  }
  if (options.schemaHistoryFilePath !== undefined &&
    (typeof options.schemaHistoryFilePath !== 'string' || options.schemaHistoryFilePath.trim().length === 0)) {
    throw new ConnectDataError('schemaHistoryFilePath must be a non-empty string');
  }
  if (options.schemaHistoryStoreOnlyCapturedTablesDdl !== undefined &&
    typeof options.schemaHistoryStoreOnlyCapturedTablesDdl !== 'boolean') {
    throw new ConnectDataError('schemaHistoryStoreOnlyCapturedTablesDdl must be a boolean');
  }
  if (options.schemaHistoryStoreOnlyCapturedDatabasesDdl !== undefined &&
    typeof options.schemaHistoryStoreOnlyCapturedDatabasesDdl !== 'boolean') {
    throw new ConnectDataError('schemaHistoryStoreOnlyCapturedDatabasesDdl must be a boolean');
  }
  const schemaHistoryStore = options.schemaHistoryStore ?? (options.schemaHistoryFilePath === undefined
    ? new MemorySchemaHistoryStore()
    : new FileSchemaHistoryStore(options.schemaHistoryFilePath));
  const { ssl, socketPath } = options.connection;
  const prefersTls = options.preferTls !== false && ssl === undefined && socketPath === undefined;
  return Object.freeze({
    flavor,
    connection: Object.freeze({
      ...(prefersTls ? { ssl: preferredMySqlTls() } : {}),
      ...options.connection,
      supportBigNumbers: true,
      bigNumberStrings: true,
      decimalNumbers: false,
      dateStrings: true,
      jsonStrings: true,
      timezone: 'Z',
    }),
    preferTls: options.preferTls ?? prefersTls,
    serverId: options.serverId,
    topicPrefix: options.topicPrefix,
    topicNamingStrategy: options.topicNamingStrategy ?? new DefaultTopicNamingStrategy({ topicPrefix: options.topicPrefix }),
    snapshotMode,
    snapshotter: options.snapshotter ?? createSnapshotterForMode(snapshotMode, options.snapshotterProperties),
    snapshotFetchSize,
    snapshotInclude: compilePatterns(options.snapshotIncludeCollectionList, 'snapshotIncludeCollectionList'),
    snapshotSelectStatementOverrides,
    snapshotLockingMode,
    snapshotLockTimeoutMs,
    databaseInclude: compilePatterns(options.databaseIncludeList, 'databaseIncludeList'),
    databaseExclude: compilePatterns(options.databaseExcludeList, 'databaseExcludeList'),
    tableInclude: compilePatterns(options.tableIncludeList, 'tableIncludeList'),
    tableExclude: compilePatterns(options.tableExcludeList, 'tableExcludeList'),
    columnInclude: compilePatterns(options.columnIncludeList, 'columnIncludeList'),
    columnExclude: compilePatterns(options.columnExcludeList, 'columnExcludeList'),
    skippedOperations: new Set(skippedOperations),
    timePrecisionMode,
    decimalHandlingMode,
    bigintUnsignedHandlingMode,
    binaryHandlingMode,
    heartbeatIntervalMs,
    heartbeatActionQuery,
    tombstonesOnDelete: options.tombstonesOnDelete ?? true,
    includeSchemaChanges,
    includeSchemaComments,
    binlogMetadataBasedSchema,
    messageKeyColumns: parseMessageKeyColumns(options.messageKeyColumns),
    provideTransactionMetadata,
    ignoreGtidOnRecovery: options.ignoreGtidOnRecovery ?? false,
    maxTransactionEvents,
    maxBufferedTransactions,
    maxQueueSize,
    reconnect: Object.freeze(reconnect),
    signalDataCollections: parseBinlogSignalCollections(options.signalDataCollectionList),
    incrementalSnapshotChunkSize,
    incrementalSnapshotWatermarkingStrategy,
    customConverters: Object.freeze([...(options.customConverters ?? [])]),
    customConverterFactoryRegistry: options.customConverterFactoryRegistry ?? new CustomConverterFactoryRegistry(),
    columnMappers: options.columnMappers ?? null,
    schemaHistoryStore,
    schemaHistoryStoreOnlyCapturedTablesDdl: options.schemaHistoryStoreOnlyCapturedTablesDdl ?? false,
    schemaHistoryStoreOnlyCapturedDatabasesDdl: options.schemaHistoryStoreOnlyCapturedDatabasesDdl ?? false,
  });
}

function parseBinlogSignalCollections(values: readonly string[] | undefined): readonly BinlogSignalDataCollection[] {
  if (values === undefined) return Object.freeze([]);
  if (!Array.isArray(values) || values.length === 0) {
    throw new ConnectDataError('signalDataCollectionList must contain at least one <database>.<table> identifier');
  }
  return Object.freeze(values.map((value) => {
    if (typeof value !== 'string') throw new ConnectDataError('signalDataCollectionList entries must be strings');
    const separator = value.indexOf('.');
    if (separator < 1 || separator === value.length - 1) {
      throw new ConnectDataError("signalDataCollectionList entries must use '<database>.<table>' form");
    }
    const database = value.slice(0, separator).trim();
    const table = value.slice(separator + 1).trim();
    if (database.length === 0 || table.length === 0) {
      throw new ConnectDataError("signalDataCollectionList entries must use '<database>.<table>' form");
    }
    return Object.freeze({ database, table, identifier: database + '.' + table });
  }));
}

function oneOf<T extends string>(value: T, allowed: readonly T[], name: string): T {
  if (!allowed.includes(value)) throw new ConnectDataError(`${name} must be one of ${allowed.join(', ')}`);
  return value;
}

function compilePatterns(patterns: readonly string[] | undefined, name: string): readonly RegExp[] | null {
  if (patterns === undefined) return null;
  if (!Array.isArray(patterns) || patterns.length === 0) {
    throw new ConnectDataError(name + ' must contain at least one regular expression');
  }
  try {
    return Object.freeze(patterns.map((pattern) => new RegExp('^(?:' + pattern + ')$')));
  } catch (error) {
    throw new ConnectDataError(name + ' contains an invalid regular expression', { cause: error });
  }
}

export function matchesAny(patterns: readonly RegExp[], value: string): boolean {
  return patterns.some((pattern) => pattern.test(value));
}

export function isIncludedTable(options: NormalizedBinlogOptions, database: string, table: string): boolean {
  if (!isIncludedDatabase(options, database)) return false;
  const fullName = database + '.' + table;
  if (options.tableInclude !== null && !matchesAny(options.tableInclude, fullName)) return false;
  return options.tableExclude === null || !matchesAny(options.tableExclude, fullName);
}

export function isIncludedDatabase(options: NormalizedBinlogOptions, database: string): boolean {
  if (SYSTEM_DATABASES.has(database.toLowerCase())) return false;
  if (options.databaseInclude !== null && !matchesAny(options.databaseInclude, database)) return false;
  return options.databaseExclude === null || !matchesAny(options.databaseExclude, database);
}

export function isSignalTable(options: NormalizedBinlogOptions, database: string, table: string): boolean {
  return options.signalDataCollections.some((signal) => signal.database === database && signal.table === table);
}

export function isStoredSchemaHistoryTable(
  options: NormalizedBinlogOptions,
  database: string,
  table: string,
): boolean {
  if (SYSTEM_DATABASES.has(database.toLowerCase())) return false;
  if (options.schemaHistoryStoreOnlyCapturedDatabasesDdl && !isIncludedDatabase(options, database)) return false;
  return !options.schemaHistoryStoreOnlyCapturedTablesDdl || isIncludedTable(options, database, table);
}
