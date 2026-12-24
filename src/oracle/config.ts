import { ConfigurationError } from '../core/errors.js';
import { compileWholeValueRegex } from '../core/regex.js';
import { createSnapshotterForMode, type Snapshotter, type SnapshotterProperties } from '../connect/snapshotter.js';
import type { ColumnMappers } from '../relational/column-mappers.js';
import type { CustomConverter } from '../relational/column-metadata.js';
import type { CustomConverterFactoryRegistry } from '../relational/custom-converters.js';
import { SchemaTopicNamingStrategy, type TopicNamingStrategy } from '../relational/topic-naming-strategy.js';
import { FileSchemaHistoryStore, MemorySchemaHistoryStore, type SchemaHistoryStore } from '../connect/schema-history.js';

export interface OracleConnectionOptions {
  readonly user?: string;
  readonly password?: string;
  readonly connectString: string;
  readonly configDir?: string;
  readonly walletLocation?: string;
  readonly walletPassword?: string;
  readonly externalAuth?: boolean;
  readonly connectionClass?: string;
  readonly privilege?: 'SYSDBA' | 'SYSOPER' | 'SYSASM' | 'SYSBACKUP' | 'SYSDG' | 'SYSKM' | 'SYSRAC';
  readonly accessToken?: string;
}

export type OracleSnapshotMode = 'initial' | 'initial_only' | 'always' | 'no_data' | 'recovery' | 'when_needed' | 'configuration_based' | 'custom';
export type OracleTransactionSnapshotBoundaryMode = 'skip' | 'transaction_view_only';
export type OracleIntervalHandlingMode = 'numeric' | 'string';
export type OracleDecimalHandlingMode = 'precise' | 'string' | 'double';
export type OracleConnectionAdapter = 'LogMiner' | 'OLR';

export interface OracleOpenLogReplicatorOptions {
  readonly source: string;
  readonly host: string;
  readonly port: number;
}

export interface OracleConnectorOptions {
  readonly connection: OracleConnectionOptions;
  readonly topicPrefix: string;
  readonly connectionAdapter?: OracleConnectionAdapter;
  readonly openLogReplicator?: OracleOpenLogReplicatorOptions;
  readonly topicNamingStrategy?: TopicNamingStrategy;
  readonly snapshotMode?: OracleSnapshotMode;
  readonly snapshotter?: Snapshotter;
  readonly snapshotterProperties?: SnapshotterProperties;
  readonly transactionSnapshotBoundaryMode?: OracleTransactionSnapshotBoundaryMode;
  readonly logMiningBufferTrackStartTimestamp?: boolean;
  readonly logMiningBufferTrackCommitTimestamp?: boolean;
  readonly snapshotFetchSize?: number;
  readonly queryFetchSize?: number;
  readonly queryTimeoutMs?: number;
  readonly schemaIncludeList?: readonly string[];
  readonly schemaExcludeList?: readonly string[];
  readonly tableIncludeList?: readonly string[];
  readonly tableExcludeList?: readonly string[];
  readonly tombstonesOnDelete?: boolean;
  readonly includeSchemaChanges?: boolean;
  readonly includeSchemaComments?: boolean;
  readonly schemaHistoryStore?: SchemaHistoryStore;
  readonly schemaHistoryFilePath?: string;
  readonly schemaHistoryStoreOnlyCapturedTablesDdl?: boolean;
  readonly intervalHandlingMode?: OracleIntervalHandlingMode;
  readonly decimalHandlingMode?: OracleDecimalHandlingMode;
  readonly logMiningPollIntervalMs?: number;
  readonly maxBufferedTransactions?: number;
  readonly maxTransactionEvents?: number;
  readonly provideTransactionMetadata?: boolean;
  readonly signalDataCollectionList?: readonly string[];
  readonly incrementalSnapshotChunkSize?: number;
  readonly incrementalSnapshotWatermarkingStrategy?: 'insert_insert' | 'insert_delete';
  readonly customConverters?: readonly CustomConverter[];
  readonly customConverterFactoryRegistry?: CustomConverterFactoryRegistry;
  readonly columnMappers?: ColumnMappers;
}

export interface NormalizedOracleConnectorOptions {
  readonly connection: OracleConnectionOptions;
  readonly topicPrefix: string;
  readonly connectionAdapter: OracleConnectionAdapter;
  readonly openLogReplicator: OracleOpenLogReplicatorOptions | null;
  readonly topicNamingStrategy: TopicNamingStrategy;
  readonly snapshotMode: OracleSnapshotMode;
  readonly snapshotter: Snapshotter;
  readonly transactionSnapshotBoundaryMode: OracleTransactionSnapshotBoundaryMode;
  readonly logMiningBufferTrackStartTimestamp: boolean;
  readonly logMiningBufferTrackCommitTimestamp: boolean;
  readonly snapshotFetchSize: number;
  readonly queryFetchSize: number;
  readonly queryTimeoutMs: number;
  readonly schemaInclude: readonly RegExp[] | null;
  readonly schemaExclude: readonly RegExp[] | null;
  readonly tableInclude: readonly RegExp[] | null;
  readonly tableExclude: readonly RegExp[] | null;
  readonly tombstonesOnDelete: boolean;
  readonly includeSchemaChanges: boolean;
  readonly includeSchemaComments: boolean;
  readonly schemaHistoryStore: SchemaHistoryStore;
  readonly schemaHistoryStoreOnlyCapturedTablesDdl: boolean;
  readonly intervalHandlingMode: OracleIntervalHandlingMode;
  readonly decimalHandlingMode: OracleDecimalHandlingMode;
  readonly logMiningPollIntervalMs: number;
  readonly maxBufferedTransactions: number;
  readonly maxTransactionEvents: number;
  readonly provideTransactionMetadata: boolean;
  readonly signalDataCollection: OracleSignalDataCollection | null;
  readonly incrementalSnapshotChunkSize: number;
  readonly incrementalSnapshotWatermarkingStrategy: 'insert_insert' | 'insert_delete';
}

export interface OracleSignalDataCollection {
  readonly database: string;
  readonly schema: string;
  readonly table: string;
  readonly identifier: string;
}

export function normalizeOracleOptions(options: OracleConnectorOptions): NormalizedOracleConnectorOptions {
  if (typeof options !== 'object' || options === null || Array.isArray(options)) {
    throw new ConfigurationError('Oracle connector options must be an object');
  }
  if (typeof options.connection !== 'object' || options.connection === null || Array.isArray(options.connection)) {
    throw new ConfigurationError('An Oracle connection object is required');
  }
  const connection = options.connection;
  if (typeof connection.connectString !== 'string' || connection.connectString.length === 0) {
    throw new ConfigurationError('Oracle connection connectString must be a non-empty string');
  }
  for (const field of ['user', 'password', 'configDir', 'walletLocation', 'walletPassword', 'connectionClass', 'accessToken'] as const) {
    const value = connection[field];
    if (value !== undefined && typeof value !== 'string') {
      throw new ConfigurationError(`Oracle connection ${field} must be a string`);
    }
  }
  if (connection.user === undefined && connection.externalAuth !== true && connection.accessToken === undefined) {
    throw new ConfigurationError('Oracle user is required unless external authentication or an access token is configured');
  }
  if (connection.externalAuth !== undefined && typeof connection.externalAuth !== 'boolean') {
    throw new ConfigurationError('Oracle connection externalAuth must be a boolean');
  }
  if (typeof options.topicPrefix !== 'string' || options.topicPrefix.length === 0) {
    throw new ConfigurationError('Oracle topicPrefix must be a non-empty string');
  }
  const connectionAdapter = options.connectionAdapter ?? 'LogMiner';
  if (connectionAdapter !== 'LogMiner' && connectionAdapter !== 'OLR') {
    throw new ConfigurationError('Oracle connectionAdapter must be LogMiner or OLR');
  }
  let openLogReplicator: OracleOpenLogReplicatorOptions | null = null;
  if (connectionAdapter === 'OLR') {
    const settings = options.openLogReplicator;
    if (settings === undefined || typeof settings !== 'object' || settings === null || Array.isArray(settings)) {
      throw new ConfigurationError('Oracle OLR connection requires openLogReplicator settings');
    }
    if (typeof settings.source !== 'string' || settings.source.trim().length === 0) {
      throw new ConfigurationError('Oracle OLR source must be a non-empty string');
    }
    if (typeof settings.host !== 'string' || settings.host.trim().length === 0) {
      throw new ConfigurationError('Oracle OLR host must be a non-empty string');
    }
    if (!Number.isInteger(settings.port) || settings.port < 1 || settings.port > 65_535) {
      throw new ConfigurationError('Oracle OLR port must be an integer between 1 and 65535');
    }
    openLogReplicator = Object.freeze({ ...settings });
  }
  const snapshotMode = options.snapshotMode ?? 'initial';
  if (!['initial', 'initial_only', 'always', 'no_data', 'recovery', 'when_needed', 'configuration_based', 'custom'].includes(snapshotMode)) {
    throw new ConfigurationError('Oracle snapshotMode must be initial, initial_only, always, no_data, recovery, when_needed, configuration_based, or custom');
  }
  const transactionSnapshotBoundaryMode = options.transactionSnapshotBoundaryMode ?? 'skip';
  if (!['skip', 'transaction_view_only'].includes(transactionSnapshotBoundaryMode)) {
    throw new ConfigurationError('transactionSnapshotBoundaryMode must be skip or transaction_view_only');
  }
  for (const field of ['logMiningBufferTrackStartTimestamp', 'logMiningBufferTrackCommitTimestamp'] as const) {
    if (options[field] !== undefined && typeof options[field] !== 'boolean') {
      throw new ConfigurationError(`${field} must be a boolean`);
    }
  }
  if (options.schemaIncludeList !== undefined && options.schemaExcludeList !== undefined) {
    throw new ConfigurationError('schemaIncludeList and schemaExcludeList cannot both be set');
  }
  if (options.tableIncludeList !== undefined && options.tableExcludeList !== undefined) {
    throw new ConfigurationError('tableIncludeList and tableExcludeList cannot both be set');
  }
  if (options.tombstonesOnDelete !== undefined && typeof options.tombstonesOnDelete !== 'boolean') {
    throw new ConfigurationError('tombstonesOnDelete must be a boolean');
  }
  if (options.includeSchemaChanges !== undefined && typeof options.includeSchemaChanges !== 'boolean') {
    throw new ConfigurationError('includeSchemaChanges must be a boolean');
  }
  if (options.includeSchemaComments !== undefined && typeof options.includeSchemaComments !== 'boolean') {
    throw new ConfigurationError('includeSchemaComments must be a boolean');
  }
  if (options.schemaHistoryStore !== undefined &&
    (typeof options.schemaHistoryStore !== 'object' || options.schemaHistoryStore === null ||
      typeof options.schemaHistoryStore.load !== 'function' || typeof options.schemaHistoryStore.append !== 'function')) {
    throw new ConfigurationError('schemaHistoryStore must provide load and append methods');
  }
  if (options.schemaHistoryFilePath !== undefined &&
    (typeof options.schemaHistoryFilePath !== 'string' || options.schemaHistoryFilePath.trim().length === 0)) {
    throw new ConfigurationError('schemaHistoryFilePath must be a non-empty string');
  }
  if (options.schemaHistoryStore !== undefined && options.schemaHistoryFilePath !== undefined) {
    throw new ConfigurationError('Configure schemaHistoryStore or schemaHistoryFilePath, not both');
  }
  if (options.schemaHistoryStoreOnlyCapturedTablesDdl !== undefined &&
    typeof options.schemaHistoryStoreOnlyCapturedTablesDdl !== 'boolean') {
    throw new ConfigurationError('schemaHistoryStoreOnlyCapturedTablesDdl must be a boolean');
  }
  const intervalHandlingMode = options.intervalHandlingMode ?? 'numeric';
  if (intervalHandlingMode !== 'numeric' && intervalHandlingMode !== 'string') {
    throw new ConfigurationError('intervalHandlingMode must be numeric or string');
  }
  const decimalHandlingMode = options.decimalHandlingMode ?? 'precise';
  if (decimalHandlingMode !== 'precise' && decimalHandlingMode !== 'string' && decimalHandlingMode !== 'double') {
    throw new ConfigurationError('decimalHandlingMode must be precise, string, or double');
  }
  if (options.provideTransactionMetadata !== undefined && typeof options.provideTransactionMetadata !== 'boolean') {
    throw new ConfigurationError('provideTransactionMetadata must be a boolean');
  }
  const signalDataCollection = parseSignalDataCollection(options.signalDataCollectionList);
  const incrementalSnapshotChunkSize = positiveInteger(
    options.incrementalSnapshotChunkSize,
    1_024,
    'incrementalSnapshotChunkSize',
  );
  const incrementalSnapshotWatermarkingStrategy = options.incrementalSnapshotWatermarkingStrategy ?? 'insert_insert';
  if (incrementalSnapshotWatermarkingStrategy !== 'insert_insert' &&
    incrementalSnapshotWatermarkingStrategy !== 'insert_delete') {
    throw new ConfigurationError('incrementalSnapshotWatermarkingStrategy must be insert_insert or insert_delete');
  }
  return Object.freeze({
    connection: Object.freeze({ ...connection }),
    topicPrefix: options.topicPrefix,
    connectionAdapter,
    openLogReplicator,
    topicNamingStrategy: options.topicNamingStrategy ?? new SchemaTopicNamingStrategy({ topicPrefix: options.topicPrefix }),
    snapshotMode,
    snapshotter: options.snapshotter ?? createSnapshotterForMode(snapshotMode, options.snapshotterProperties),
    transactionSnapshotBoundaryMode,
    logMiningBufferTrackStartTimestamp: options.logMiningBufferTrackStartTimestamp ?? true,
    logMiningBufferTrackCommitTimestamp: options.logMiningBufferTrackCommitTimestamp ?? true,
    snapshotFetchSize: positiveInteger(options.snapshotFetchSize, 1_000, 'snapshotFetchSize'),
    queryFetchSize: nonNegativeInteger(options.queryFetchSize, 10_000, 'queryFetchSize'),
    queryTimeoutMs: nonNegativeInteger(options.queryTimeoutMs, 600_000, 'queryTimeoutMs'),
    schemaInclude: compilePatternList(options.schemaIncludeList, 'schemaIncludeList'),
    schemaExclude: compilePatternList(options.schemaExcludeList, 'schemaExcludeList'),
    tableInclude: compilePatternList(options.tableIncludeList, 'tableIncludeList'),
    tableExclude: compilePatternList(options.tableExcludeList, 'tableExcludeList'),
    tombstonesOnDelete: options.tombstonesOnDelete ?? true,
    includeSchemaChanges: options.includeSchemaChanges ?? true,
    includeSchemaComments: options.includeSchemaComments ?? false,
    schemaHistoryStore: options.schemaHistoryStore ?? (options.schemaHistoryFilePath === undefined
      ? new MemorySchemaHistoryStore()
      : new FileSchemaHistoryStore(options.schemaHistoryFilePath)),
    schemaHistoryStoreOnlyCapturedTablesDdl: options.schemaHistoryStoreOnlyCapturedTablesDdl ?? false,
    intervalHandlingMode,
    decimalHandlingMode,
    logMiningPollIntervalMs: nonNegativeInteger(options.logMiningPollIntervalMs, 1_000, 'logMiningPollIntervalMs'),
    maxBufferedTransactions: positiveInteger(options.maxBufferedTransactions, 8, 'maxBufferedTransactions'),
    maxTransactionEvents: positiveInteger(options.maxTransactionEvents, Number.MAX_SAFE_INTEGER, 'maxTransactionEvents'),
    provideTransactionMetadata: options.provideTransactionMetadata ?? false,
    signalDataCollection,
    incrementalSnapshotChunkSize,
    incrementalSnapshotWatermarkingStrategy,
  });
}

function parseSignalDataCollection(values: readonly string[] | undefined): OracleSignalDataCollection | null {
  if (values === undefined) return null;
  if (!Array.isArray(values)) throw new ConfigurationError('Oracle signal.data.collection must be an array');
  if (values.length === 0) return null;
  if (values.length !== 1 || typeof values[0] !== 'string') {
    throw new ConfigurationError('Oracle signal.data.collection must contain exactly one table identifier');
  }
  const parts = values[0]!.trim().split('.').map((part) => part.trim());
  if (parts.length < 3 || parts.some((part) => part.length === 0)) {
    throw new ConfigurationError('Oracle signal.data.collection must use <database>.<schema>.<table> form');
  }
  const [schema, table] = parts.slice(-2) as [string, string];
  const database = parts.slice(0, -2).join('.');
  return Object.freeze({ database, schema, table, identifier: `${database}.${schema}.${table}` });
}

function compilePatternList(patterns: readonly string[] | undefined, name: string): readonly RegExp[] | null {
  if (patterns === undefined) return null;
  if (!Array.isArray(patterns) || patterns.some((pattern) => typeof pattern !== 'string' || pattern.length === 0)) {
    throw new ConfigurationError(`${name} must be an array of non-empty regular expression strings`);
  }
  try {
    return Object.freeze(patterns.map(compileWholeValueRegex));
  } catch (error) {
    throw new ConfigurationError(`${name} contains an invalid regular expression`, { cause: error });
  }
}

function positiveInteger(value: number | undefined, fallback: number, name: string): number {
  const normalized = value ?? fallback;
  if (!Number.isSafeInteger(normalized) || normalized < 1) {
    throw new ConfigurationError(`${name} must be a positive safe integer`);
  }
  return normalized;
}

function nonNegativeInteger(value: number | undefined, fallback: number, name: string): number {
  const normalized = value ?? fallback;
  if (!Number.isSafeInteger(normalized) || normalized < 0 || normalized > 2_147_483_647) {
    throw new ConfigurationError(`${name} must be an integer between 0 and 2147483647`);
  }
  return normalized;
}
