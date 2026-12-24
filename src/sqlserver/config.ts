import type { config as MssqlConfig } from 'mssql';
import { ConnectDataError } from '../connect/data.js';
import { compileWholeValueRegex } from '../core/regex.js';
import { createSnapshotterForMode, type Snapshotter, type SnapshotterProperties } from '../connect/snapshotter.js';
import type { ColumnMappers } from '../relational/column-mappers.js';
import type { CustomConverter } from '../relational/column-metadata.js';
import type { CustomConverterFactoryRegistry } from '../relational/custom-converters.js';
import { SchemaTopicNamingStrategy, type TopicNamingStrategy } from '../relational/topic-naming-strategy.js';
import {
  FileSchemaHistoryStore,
  MemorySchemaHistoryStore,
  type SchemaHistoryStore,
} from '../connect/schema-history.js';

export type SqlServerSnapshotMode =
  | 'initial'
  | 'initial_only'
  | 'no_data'
  | 'always'
  | 'never'
  | 'recovery'
  | 'when_needed'
  | 'when_needed_no_data'
  | 'configuration_based'
  | 'custom';
export type SqlServerSnapshotIsolationMode = 'snapshot' | 'repeatable_read' | 'read_committed' | 'read_uncommitted' | 'exclusive';
export type SqlServerDataQueryMode = 'direct' | 'function';
export type SqlServerConnectionOptions = Omit<MssqlConfig, 'database'> & { readonly database: string };

export interface SqlServerConnectorOptions {
  readonly connection: SqlServerConnectionOptions;
  readonly topicPrefix: string;
  readonly topicNamingStrategy?: TopicNamingStrategy;
  readonly snapshotMode?: SqlServerSnapshotMode;
  readonly snapshotter?: Snapshotter;
  readonly snapshotterProperties?: SnapshotterProperties;
  readonly snapshotIsolationMode?: SqlServerSnapshotIsolationMode;
  readonly dataQueryMode?: SqlServerDataQueryMode;
  readonly streamingFetchSize?: number;
  readonly tableIncludeList?: readonly string[];
  readonly tableExcludeList?: readonly string[];
  readonly snapshotFetchSize?: number;
  readonly schemaHistoryStore?: SchemaHistoryStore;
  readonly schemaHistoryFilePath?: string;
  readonly schemaHistoryStoreOnlyCapturedTablesDdl?: boolean;
  readonly tombstonesOnDelete?: boolean;
  readonly provideTransactionMetadata?: boolean;
  readonly includeSchemaChanges?: boolean;
  readonly includeSchemaComments?: boolean;
  readonly maxBufferedTransactions?: number;
  readonly maxTransactionsPerIteration?: number;
  readonly maxTransactionEvents?: number;
  readonly signalDataCollectionList?: readonly string[];
  readonly incrementalSnapshotChunkSize?: number;
  readonly incrementalSnapshotWatermarkingStrategy?: 'insert_insert' | 'insert_delete';
  readonly incrementalSnapshotOptionRecompile?: boolean;
  /** Retries of the change stream and of incremental snapshots after a transient SQL Server or network error. */
  readonly reconnect?: {
    readonly initialDelayMs?: number;
    readonly maxDelayMs?: number;
    readonly maxRetries?: number;
  };
  readonly customConverters?: readonly CustomConverter[];
  readonly customConverterFactoryRegistry?: CustomConverterFactoryRegistry;
  readonly columnMappers?: ColumnMappers;
}

export interface NormalizedSqlServerConnectorOptions {
  readonly connection: SqlServerConnectionOptions;
  readonly database: string;
  readonly topicPrefix: string;
  readonly topicNamingStrategy: TopicNamingStrategy;
  readonly snapshotMode: SqlServerSnapshotMode;
  readonly snapshotter: Snapshotter;
  readonly snapshotIsolationMode: SqlServerSnapshotIsolationMode;
  readonly dataQueryMode: SqlServerDataQueryMode;
  readonly streamingFetchSize: number;
  readonly tableIncludeList: readonly string[];
  readonly tableExcludeList: readonly string[];
  readonly tableInclude: readonly RegExp[] | null;
  readonly tableExclude: readonly RegExp[] | null;
  readonly snapshotFetchSize: number;
  readonly schemaHistoryStore: SchemaHistoryStore;
  readonly schemaHistoryStoreOnlyCapturedTablesDdl: boolean;
  readonly tombstonesOnDelete: boolean;
  readonly provideTransactionMetadata: boolean;
  readonly includeSchemaChanges: boolean;
  readonly includeSchemaComments: boolean;
  readonly maxBufferedTransactions: number;
  readonly maxTransactionsPerIteration: number;
  readonly maxTransactionEvents: number;
  readonly signalDataCollection: SqlServerSignalDataCollection | null;
  readonly incrementalSnapshotChunkSize: number;
  readonly incrementalSnapshotWatermarkingStrategy: 'insert_insert' | 'insert_delete';
  readonly incrementalSnapshotOptionRecompile: boolean;
  readonly reconnect: {
    readonly initialDelayMs: number;
    readonly maxDelayMs: number;
    readonly maxRetries: number;
  };
}

export interface SqlServerSignalDataCollection {
  readonly database: string;
  readonly schema: string;
  readonly table: string;
  readonly identifier: string;
}

const SNAPSHOT_MODES: readonly SqlServerSnapshotMode[] = [
  'initial', 'initial_only', 'no_data', 'always', 'never', 'recovery', 'when_needed', 'when_needed_no_data',
  'configuration_based', 'custom',
];
const ISOLATION_MODES: readonly SqlServerSnapshotIsolationMode[] = [
  'snapshot', 'repeatable_read', 'read_committed', 'read_uncommitted', 'exclusive',
];
const DATA_QUERY_MODES: readonly SqlServerDataQueryMode[] = ['direct', 'function'];

export function normalizeSqlServerOptions(
  options: SqlServerConnectorOptions,
): NormalizedSqlServerConnectorOptions {
  if (!isRecord(options)) throw new ConnectDataError('SQL Server connector options must be an object');
  const connection = options.connection;
  if (!isRecord(connection)) throw new ConnectDataError('A SQL Server connection configuration is required');
  if (typeof connection.server !== 'string' || connection.server.trim().length === 0) {
    throw new ConnectDataError('SQL Server connection server must be a non-empty string');
  }
  if (connection.database !== undefined &&
    (typeof connection.database !== 'string' || connection.database.trim().length === 0)) {
    throw new ConnectDataError('SQL Server connection database must be a non-empty string');
  }
  const database = connection.database;
  if (typeof database !== 'string') throw new ConnectDataError('SQL Server connection database is required');
  if (typeof options.topicPrefix !== 'string' || options.topicPrefix.trim().length === 0) {
    throw new ConnectDataError('topicPrefix must be a non-empty string');
  }
  if (options.tableIncludeList !== undefined && options.tableExcludeList !== undefined) {
    throw new ConnectDataError('tableIncludeList and tableExcludeList are mutually exclusive');
  }
  const tableIncludeList = normalizeList(options.tableIncludeList, 'tableIncludeList');
  const tableExcludeList = normalizeList(options.tableExcludeList, 'tableExcludeList');
  const tableInclude = compilePatterns(tableIncludeList, 'tableIncludeList');
  const tableExclude = compilePatterns(tableExcludeList, 'tableExcludeList');
  const snapshotMode = enumOption(options.snapshotMode, 'initial', SNAPSHOT_MODES, 'snapshotMode');
  const snapshotIsolationMode = enumOption(
    options.snapshotIsolationMode,
    'repeatable_read',
    ISOLATION_MODES,
    'snapshotIsolationMode',
  );
  const dataQueryMode = enumOption(options.dataQueryMode, 'direct', DATA_QUERY_MODES, 'dataQueryMode');
  const streamingFetchSize = nonNegativeInteger(options.streamingFetchSize, 0, 'streamingFetchSize');
  const snapshotFetchSize = positiveInteger(options.snapshotFetchSize, 1_000, 'snapshotFetchSize');
  if (options.schemaHistoryStore !== undefined &&
    (typeof options.schemaHistoryStore !== 'object' || options.schemaHistoryStore === null ||
      typeof options.schemaHistoryStore.load !== 'function' || typeof options.schemaHistoryStore.append !== 'function')) {
    throw new ConnectDataError('schemaHistoryStore must provide load and append methods');
  }
  if (options.schemaHistoryFilePath !== undefined &&
    (typeof options.schemaHistoryFilePath !== 'string' || options.schemaHistoryFilePath.trim().length === 0)) {
    throw new ConnectDataError('schemaHistoryFilePath must be a non-empty string');
  }
  if (options.schemaHistoryStore !== undefined && options.schemaHistoryFilePath !== undefined) {
    throw new ConnectDataError('Configure schemaHistoryStore or schemaHistoryFilePath, not both');
  }
  if (options.schemaHistoryStoreOnlyCapturedTablesDdl !== undefined &&
    typeof options.schemaHistoryStoreOnlyCapturedTablesDdl !== 'boolean') {
    throw new ConnectDataError('schemaHistoryStoreOnlyCapturedTablesDdl must be a boolean');
  }
  const maxBufferedTransactions = positiveInteger(options.maxBufferedTransactions, 128, 'maxBufferedTransactions');
  const maxTransactionsPerIteration = nonNegativeInteger(
    options.maxTransactionsPerIteration,
    500,
    'maxTransactionsPerIteration',
  );
  const maxTransactionEvents = positiveInteger(options.maxTransactionEvents, 1_000_000, 'maxTransactionEvents');
  const signalDataCollection = parseSignalDataCollection(options.signalDataCollectionList, database);
  const incrementalSnapshotChunkSize = positiveInteger(
    options.incrementalSnapshotChunkSize,
    1_024,
    'incrementalSnapshotChunkSize',
  );
  const incrementalSnapshotWatermarkingStrategy = enumOption(
    options.incrementalSnapshotWatermarkingStrategy,
    'insert_insert',
    ['insert_insert', 'insert_delete'],
    'incrementalSnapshotWatermarkingStrategy',
  );
  if (options.tombstonesOnDelete !== undefined && typeof options.tombstonesOnDelete !== 'boolean') {
    throw new ConnectDataError('tombstonesOnDelete must be a boolean');
  }
  if (options.provideTransactionMetadata !== undefined && typeof options.provideTransactionMetadata !== 'boolean') {
    throw new ConnectDataError('provideTransactionMetadata must be a boolean');
  }
  if (options.includeSchemaChanges !== undefined && typeof options.includeSchemaChanges !== 'boolean') {
    throw new ConnectDataError('includeSchemaChanges must be a boolean');
  }
  if (options.includeSchemaComments !== undefined && typeof options.includeSchemaComments !== 'boolean') {
    throw new ConnectDataError('includeSchemaComments must be a boolean');
  }
  if (options.incrementalSnapshotOptionRecompile !== undefined &&
    typeof options.incrementalSnapshotOptionRecompile !== 'boolean') {
    throw new ConnectDataError('incrementalSnapshotOptionRecompile must be a boolean');
  }

  if (options.reconnect !== undefined && !isRecord(options.reconnect)) {
    throw new ConnectDataError('reconnect must be an object');
  }
  const initialDelayMs = nonNegativeInteger(options.reconnect?.initialDelayMs, 1_000, 'reconnect.initialDelayMs');
  const maxDelayMs = nonNegativeInteger(options.reconnect?.maxDelayMs, Math.max(30_000, initialDelayMs), 'reconnect.maxDelayMs');
  const maxRetries = options.reconnect?.maxRetries ?? Number.POSITIVE_INFINITY;
  if (maxDelayMs < initialDelayMs || maxDelayMs > 2_147_483_647) {
    throw new ConnectDataError('reconnect.maxDelayMs must be between reconnect.initialDelayMs and 2147483647');
  }
  if (maxRetries !== Number.POSITIVE_INFINITY) nonNegativeInteger(maxRetries, 0, 'reconnect.maxRetries');

  const optionsObject = options.connection.options;
  const poolObject = options.connection.pool;
  const frozenConnection = Object.freeze({
    ...options.connection,
    database,
    ...(optionsObject === undefined ? {} : { options: Object.freeze({ ...optionsObject }) }),
    ...(poolObject === undefined ? {} : { pool: Object.freeze({ ...poolObject }) }),
  }) as SqlServerConnectionOptions;
  return Object.freeze({
    connection: frozenConnection,
    database,
    topicPrefix: options.topicPrefix,
    topicNamingStrategy: options.topicNamingStrategy ?? new SchemaTopicNamingStrategy({
      topicPrefix: options.topicPrefix,
      multiPartitionMode: true,
    }),
    snapshotMode,
    snapshotter: options.snapshotter ?? createSnapshotterForMode(snapshotMode, options.snapshotterProperties),
    snapshotIsolationMode,
    dataQueryMode,
    streamingFetchSize,
    tableIncludeList,
    tableExcludeList,
    tableInclude,
    tableExclude,
    snapshotFetchSize,
    schemaHistoryStore: options.schemaHistoryStore ?? (options.schemaHistoryFilePath === undefined
      ? new MemorySchemaHistoryStore()
      : new FileSchemaHistoryStore(options.schemaHistoryFilePath)),
    schemaHistoryStoreOnlyCapturedTablesDdl: options.schemaHistoryStoreOnlyCapturedTablesDdl ?? false,
    tombstonesOnDelete: options.tombstonesOnDelete ?? true,
    provideTransactionMetadata: options.provideTransactionMetadata ?? false,
    includeSchemaChanges: options.includeSchemaChanges ?? true,
    includeSchemaComments: options.includeSchemaComments ?? false,
    maxBufferedTransactions,
    maxTransactionsPerIteration,
    maxTransactionEvents,
    signalDataCollection,
    incrementalSnapshotChunkSize,
    incrementalSnapshotWatermarkingStrategy,
    incrementalSnapshotOptionRecompile: options.incrementalSnapshotOptionRecompile ?? false,
    reconnect: Object.freeze({ initialDelayMs, maxDelayMs, maxRetries }),
  });
}

function parseSignalDataCollection(
  values: readonly string[] | undefined,
  database: string,
): SqlServerSignalDataCollection | null {
  if (values === undefined) return null;
  if (!Array.isArray(values)) {
    throw new ConnectDataError('SQL Server signal.data.collection must be an array');
  }
  if (values.length === 0) return null;
  if (values.length !== 1 || typeof values[0] !== 'string') {
    throw new ConnectDataError('SQL Server signal.data.collection must contain exactly one table identifier');
  }
  const parts = values[0]!.trim().split('.').map((part) => part.trim());
  if (parts.length === 2) parts.unshift(database);
  if (parts.length !== 3 || parts.some((part) => part.length === 0)) {
    throw new ConnectDataError('SQL Server signal.data.collection must use <database>.<schema>.<table> form');
  }
  if (parts[0]!.toLowerCase() !== database.toLowerCase()) {
    throw new ConnectDataError(`SQL Server signal data collection must be in database ${database}`);
  }
  return Object.freeze({
    database: parts[0]!,
    schema: parts[1]!,
    table: parts[2]!,
    identifier: parts.join('.'),
  });
}

function normalizeList(value: readonly string[] | undefined, name: string): readonly string[] {
  if (value === undefined) return Object.freeze([]);
  if (!Array.isArray(value) || value.some((item) => typeof item !== 'string' || item.length === 0)) {
    throw new ConnectDataError(`${name} must be an array of non-empty regular expressions`);
  }
  return Object.freeze([...value]);
}

function compilePatterns(values: readonly string[], name: string): readonly RegExp[] | null {
  if (values.length === 0) return null;
  try {
    return Object.freeze(values.map(compileWholeValueRegex));
  } catch (error) {
    throw new ConnectDataError(`${name} contains an invalid regular expression`, { cause: error });
  }
}

function enumOption<T extends string>(
  value: T | undefined,
  fallback: T,
  allowed: readonly T[],
  name: string,
): T {
  const selected = value ?? fallback;
  if (!allowed.includes(selected)) throw new ConnectDataError(`${name} must be one of ${allowed.join(', ')}`);
  return selected;
}

function positiveInteger(value: number | undefined, fallback: number, name: string): number {
  const selected = value ?? fallback;
  if (!Number.isSafeInteger(selected) || selected < 1) throw new ConnectDataError(`${name} must be a positive safe integer`);
  return selected;
}

function nonNegativeInteger(value: number | undefined, fallback: number, name: string): number {
  const selected = value ?? fallback;
  if (!Number.isSafeInteger(selected) || selected < 0) {
    throw new ConnectDataError(`${name} must be a non-negative safe integer`);
  }
  return selected;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
