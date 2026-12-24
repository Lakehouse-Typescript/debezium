import type { ConnectionOptions } from 'node:tls';
import { Buffer } from 'node:buffer';
import type { Client, ClientConfig } from 'pg';
import { ConfigurationError } from '../core/errors.js';
import { compileWholeValueRegex } from '../core/regex.js';
import type { SourceIdentity } from '../core/offset-store.js';
import { createSnapshotterForMode, type Snapshotter, type SnapshotterProperties } from '../connect/snapshotter.js';
import type { ColumnMappers } from '../relational/column-mappers.js';
import type { CustomConverter } from '../relational/column-metadata.js';
import type { CustomConverterFactoryRegistry } from '../relational/custom-converters.js';
import { parseMessageKeyColumns, type MessageKeyColumnMapping } from '../relational/message-key-columns.js';
import { assertTemporalPrecisionMode, type TemporalPrecisionMode } from '../relational/temporal-precision.js';
import { SchemaTopicNamingStrategy, type TopicNamingStrategy } from '../relational/topic-naming-strategy.js';

export type HstoreHandlingMode = 'json' | 'map' | 'raw';
export type PostgresPluginName = 'pgoutput' | 'decoderbufs';
export type BinaryHandlingMode = 'bytes' | 'base64' | 'base64-url-safe' | 'hex';
export type PgoutputDataFormat = 'text' | 'binary';
export type PgoutputOrigin = 'any' | 'none';

export interface PostgresSignalDataCollection {
  readonly schema: string;
  readonly table: string;
  readonly identifier: string;
}
export type PostgresOffsetMismatchStrategy = 'no_validation' | 'trust_offset' | 'trust_slot' | 'trust_greater_lsn';
export type PostgresLsnFlushMode = 'connector' | 'manual' | 'connector_and_driver';
export type PostgresLsnFlushTimeoutAction = 'fail' | 'warn' | 'ignore';
export type PostgresReplicaIdentityMode = 'DEFAULT' | 'FULL' | 'NOTHING' | 'INDEX';
export interface PostgresReplicaIdentityOverride {
  readonly pattern: RegExp;
  readonly mode: PostgresReplicaIdentityMode;
  readonly indexName?: string;
}
export type IntervalHandlingMode = 'numeric' | 'string';
export type DecimalHandlingMode = 'precise' | 'string' | 'double';
export type SnapshotIsolationMode = 'serializable' | 'repeatable-read' | 'read-committed' | 'read-uncommitted';
export type PublicationAutoCreateMode = 'disabled' | 'all-tables' | 'filtered' | 'no-tables';

export const DEFAULT_UNAVAILABLE_VALUE_PLACEHOLDER = '__debezium_unavailable_value';
export const DEFAULT_HEARTBEAT_TOPIC_PREFIX = '__debezium-heartbeat';
export const DEFAULT_POSTGRES_STREAMING_BATCH_SIZE = 128;
const MAX_TIMER_DELAY_MS = 2_147_483_647;
const DEFAULT_CONNECTION_TIMEOUT_MS = 10_000;
const DEFAULT_SNAPSHOT_LOCK_TIMEOUT_MS = 10_000;

export type PostgresSkippedOperation = 'c' | 'u' | 'd' | 't';
const SKIPPABLE_OPERATIONS: ReadonlySet<unknown> = new Set<PostgresSkippedOperation>(['c', 'u', 'd', 't']);

export interface PostgresConnectionOptions {
  readonly host?: string;
  readonly port?: number;
  readonly database: string;
  readonly user?: string;
  readonly password?: string;
  readonly ssl?: boolean | ConnectionOptions;
  readonly applicationName?: string;
  readonly connectionTimeoutMillis?: number;
}

export interface PostgresConnectorOptions {
  readonly connection: PostgresConnectionOptions;
  readonly slotName: string;
  readonly publicationName: string;
  readonly topicPrefix: string;
  readonly topicNamingStrategy?: TopicNamingStrategy;
  readonly pluginName?: PostgresPluginName;
  readonly dropSlotOnStop?: boolean;
  readonly slotFailover?: boolean;
  readonly offsetMismatchStrategy?: PostgresOffsetMismatchStrategy;
  readonly slotStreamParams?: string;
  readonly slotMaxRetries?: number;
  readonly slotRetryDelayMs?: number;
  readonly statusUpdateIntervalMs?: number;
  readonly streamingBatchSize?: number;
  readonly streamingBatchIntervalMs?: number;
  readonly streamingBatchMaxBytes?: number;
  readonly lsnFlushMode?: PostgresLsnFlushMode;
  readonly flushLsnSource?: boolean;
  readonly lsnFlushTimeoutMs?: number;
  readonly lsnFlushTimeoutAction?: PostgresLsnFlushTimeoutAction;
  readonly replicaIdentityAutosetValues?: string;
  readonly publicationAutoCreateMode?: PublicationAutoCreateMode;
  readonly publishViaPartitionRoot?: boolean;
  readonly snapshotMode?: 'initial' | 'initial-only' | 'always' | 'no-data' | 'when-needed' | 'configuration_based' | 'custom';
  readonly snapshotter?: Snapshotter;
  readonly snapshotterProperties?: SnapshotterProperties;
  readonly snapshotIsolationMode?: SnapshotIsolationMode;
  readonly snapshotDelayMs?: number;
  /** Replaces the rows a snapshot reads from a table, by `schema.table` name. The query must return every captured column. */
  readonly snapshotSelectStatementOverrides?: Readonly<Record<string, string>>;
  readonly schemaIncludeList?: readonly string[];
  readonly schemaExcludeList?: readonly string[];
  readonly tableIncludeList?: readonly string[];
  readonly tableExcludeList?: readonly string[];
  readonly snapshotIncludeCollectionList?: readonly string[];
  readonly columnIncludeList?: readonly string[];
  readonly columnExcludeList?: readonly string[];
  /** Key columns by table, as `<table-pattern>:<column>[,<column>...][;...]`. Other tables use their primary key. */
  readonly messageKeyColumns?: string;
  /** Streamed operations to leave out. `PostgresConnector` captures all by default; Connect properties skip truncates. */
  readonly skippedOperations?: readonly PostgresSkippedOperation[];
  readonly skipMessagesWithoutChange?: boolean;
  readonly messagePrefixIncludeList?: readonly string[];
  readonly messagePrefixExcludeList?: readonly string[];
  readonly signalDataCollectionList?: readonly string[];
  readonly readOnly?: boolean;
  readonly incrementalSnapshotChunkSize?: number;
  readonly incrementalSnapshotWatermarkingStrategy?: 'insert_insert' | 'insert_delete';
  readonly snapshotBatchSize?: number;
  readonly snapshotLockingMode?: 'none' | 'shared';
  readonly snapshotLockTimeoutMs?: number;
  /** Stops the connector when one transaction has more events. Unlimited by default. */
  readonly maxTransactionEvents?: number;
  /** Stops the connector when the events of one transaction take more JSON bytes. Unlimited by default. */
  readonly maxTransactionBytes?: number;
  readonly tombstonesOnDelete?: boolean;
  readonly provideTransactionMetadata?: boolean;
  readonly includeSchemaChanges?: boolean;
  readonly includeSchemaComments?: boolean;
  readonly hstoreHandlingMode?: HstoreHandlingMode;
  readonly binaryHandlingMode?: BinaryHandlingMode;
  readonly pgoutputDataFormat?: PgoutputDataFormat;
  readonly pgoutputOrigin?: PgoutputOrigin;
  readonly intervalHandlingMode?: IntervalHandlingMode;
  readonly decimalHandlingMode?: DecimalHandlingMode;
  /** Representation of dates, times, and timestamps in Connect records. */
  readonly timePrecisionMode?: TemporalPrecisionMode;
  readonly moneyFractionDigits?: number;
  readonly heartbeatIntervalMs?: number;
  /** Statement run in the source database with every heartbeat. */
  readonly heartbeatActionQuery?: string;
  readonly heartbeatTopicPrefix?: string;
  readonly unavailableValuePlaceholder?: string;
  readonly customConverters?: readonly CustomConverter[];
  readonly customConverterFactoryRegistry?: CustomConverterFactoryRegistry;
  readonly columnMappers?: ColumnMappers;
  readonly reconnect?: {
    readonly initialDelayMs?: number;
    readonly maxDelayMs?: number;
    readonly maxRetries?: number;
  };
}

export interface NormalizedPostgresConnectorOptions {
  readonly connection: PostgresConnectionOptions;
  readonly slotName: string;
  readonly publicationName: string;
  readonly topicPrefix: string;
  readonly topicNamingStrategy: TopicNamingStrategy;
  readonly pluginName: PostgresPluginName;
  readonly dropSlotOnStop: boolean;
  readonly slotFailover: boolean;
  readonly offsetMismatchStrategy: PostgresOffsetMismatchStrategy;
  readonly slotStreamParams: string;
  readonly slotMaxRetries: number;
  readonly slotRetryDelayMs: number;
  readonly statusUpdateIntervalMs: number;
  readonly streamingBatchSize: number;
  readonly streamingBatchIntervalMs: number;
  readonly streamingBatchMaxBytes: number;
  readonly lsnFlushMode: PostgresLsnFlushMode;
  readonly lsnFlushTimeoutMs: number;
  readonly lsnFlushTimeoutAction: PostgresLsnFlushTimeoutAction;
  readonly replicaIdentityAutosetValues: string;
  readonly replicaIdentityOverrides: readonly PostgresReplicaIdentityOverride[];
  readonly publicationAutoCreateMode: PublicationAutoCreateMode;
  readonly publishViaPartitionRoot: boolean;
  readonly snapshotMode: 'initial' | 'initial-only' | 'always' | 'no-data' | 'when-needed' | 'configuration_based' | 'custom';
  readonly snapshotter: Snapshotter;
  readonly snapshotIsolationMode: SnapshotIsolationMode;
  readonly snapshotDelayMs: number;
  readonly snapshotSelectStatementOverrides: Readonly<Record<string, string>>;
  readonly schemaIncludeList: readonly string[];
  readonly schemaExcludeList: readonly string[];
  readonly tableIncludeList: readonly string[];
  readonly tableExcludeList: readonly string[];
  readonly snapshotIncludeCollectionList: readonly string[];
  readonly columnIncludeList: readonly string[];
  readonly columnExcludeList: readonly string[];
  readonly messageKeyColumns: readonly MessageKeyColumnMapping[];
  readonly skippedOperations: ReadonlySet<PostgresSkippedOperation>;
  readonly skipMessagesWithoutChange: boolean;
  readonly messagePrefixIncludeList: readonly string[];
  readonly messagePrefixExcludeList: readonly string[];
  readonly signalDataCollections: readonly PostgresSignalDataCollection[];
  readonly readOnly: boolean;
  readonly incrementalSnapshotChunkSize: number;
  readonly incrementalSnapshotWatermarkingStrategy: 'insert_insert' | 'insert_delete';
  readonly snapshotBatchSize: number;
  readonly snapshotLockingMode: 'none' | 'shared';
  readonly snapshotLockTimeoutMs: number;
  readonly maxTransactionEvents: number | null;
  readonly maxTransactionBytes: number | null;
  readonly tombstonesOnDelete: boolean;
  readonly provideTransactionMetadata: boolean;
  readonly includeSchemaChanges: boolean;
  readonly includeSchemaComments: boolean;
  readonly hstoreHandlingMode: HstoreHandlingMode;
  readonly binaryHandlingMode: BinaryHandlingMode;
  readonly pgoutputDataFormat: PgoutputDataFormat;
  readonly pgoutputOrigin: PgoutputOrigin;
  readonly intervalHandlingMode: IntervalHandlingMode;
  readonly decimalHandlingMode: DecimalHandlingMode;
  readonly timePrecisionMode: TemporalPrecisionMode;
  readonly moneyFractionDigits: number;
  readonly heartbeatIntervalMs: number;
  readonly heartbeatActionQuery: string | null;
  readonly heartbeatTopicPrefix: string;
  readonly unavailableValuePlaceholder: string;
  readonly reconnect: {
    readonly initialDelayMs: number;
    readonly maxDelayMs: number;
    readonly maxRetries: number;
  };
  readonly identity: Omit<SourceIdentity, 'sinkIdentity'>;
}

export function normalizePostgresOptions(
  options: PostgresConnectorOptions,
): NormalizedPostgresConnectorOptions {
  if (typeof options !== 'object' || options === null || Array.isArray(options)) {
    throw new ConfigurationError('Connector options must be an object');
  }
  const connection = options.connection;
  if (typeof connection !== 'object' || connection === null || Array.isArray(connection)) {
    throw new ConfigurationError('A PostgreSQL connection object is required');
  }
  if (typeof connection.database !== 'string' || connection.database.length === 0) {
    throw new ConfigurationError('A PostgreSQL database name is required');
  }
  for (const name of ['host', 'user', 'password', 'applicationName'] as const) {
    const value = connection[name];
    if (value !== undefined && typeof value !== 'string') {
      throw new ConfigurationError(`PostgreSQL connection ${name} must be a string`);
    }
  }
  if (connection.host !== undefined && connection.host.length === 0) {
    throw new ConfigurationError('PostgreSQL host must be a non-empty string');
  }
  if (connection.connectionTimeoutMillis !== undefined &&
    (!Number.isSafeInteger(connection.connectionTimeoutMillis) || connection.connectionTimeoutMillis < 0 ||
      connection.connectionTimeoutMillis > MAX_TIMER_DELAY_MS)) {
    throw new ConfigurationError('connectionTimeoutMillis must be an integer between 0 and 2147483647');
  }
  if (connection.ssl !== undefined && typeof connection.ssl !== 'boolean' &&
    (typeof connection.ssl !== 'object' || connection.ssl === null || Array.isArray(connection.ssl))) {
    throw new ConfigurationError('PostgreSQL ssl must be a boolean or TLS options object');
  }
  validateReplicationSlotName(options.slotName);
  validateIdentifier(options.publicationName, 'publicationName');
  const pluginName = options.pluginName ?? 'decoderbufs';
  if (pluginName !== 'pgoutput' && pluginName !== 'decoderbufs') {
    throw new ConfigurationError('pluginName must be pgoutput or decoderbufs');
  }
  const publicationAutoCreateMode = options.publicationAutoCreateMode ?? 'all-tables';
  if (publicationAutoCreateMode !== 'disabled' && publicationAutoCreateMode !== 'all-tables' &&
    publicationAutoCreateMode !== 'filtered' && publicationAutoCreateMode !== 'no-tables') {
    throw new ConfigurationError('publicationAutoCreateMode must be disabled, all-tables, filtered, or no-tables');
  }
  const schemaIncludeList = normalizeTableFilter(options.schemaIncludeList, 'schemaIncludeList');
  const schemaExcludeList = normalizeTableFilter(options.schemaExcludeList, 'schemaExcludeList');
  if (schemaIncludeList.length && schemaExcludeList.length) {
    throw new ConfigurationError('schemaIncludeList and schemaExcludeList cannot both be set');
  }
  const messageKeyColumns = parseMessageKeyColumns(options.messageKeyColumns);
  const skippedOperations = options.skippedOperations ?? [];
  if (!Array.isArray(skippedOperations) || skippedOperations.some((operation) => !SKIPPABLE_OPERATIONS.has(operation))) {
    throw new ConfigurationError('skippedOperations must contain only c, u, d, or t');
  }
  const timePrecisionMode = options.timePrecisionMode ?? 'adaptive';
  assertTemporalPrecisionMode(timePrecisionMode, 'timePrecisionMode');
  const snapshotSelectStatementOverrides = options.snapshotSelectStatementOverrides ?? {};
  if (typeof snapshotSelectStatementOverrides !== 'object' || Array.isArray(snapshotSelectStatementOverrides) ||
    Object.values(snapshotSelectStatementOverrides).some((query) => typeof query !== 'string' || query.trim().length === 0)) {
    throw new ConfigurationError('snapshotSelectStatementOverrides must map schema.table names to SELECT statements');
  }
  const tableIncludeList = normalizeTableFilter(options.tableIncludeList, 'tableIncludeList');
  const tableExcludeList = normalizeTableFilter(options.tableExcludeList, 'tableExcludeList');
  if (tableIncludeList.length && tableExcludeList.length) {
    throw new ConfigurationError('tableIncludeList and tableExcludeList cannot both be set');
  }
  const snapshotIncludeCollectionList = normalizeTableFilter(
    options.snapshotIncludeCollectionList,
    'snapshotIncludeCollectionList',
  );
  if (snapshotIncludeCollectionList.length > 0 && tableIncludeList.length === 0) {
    throw new ConfigurationError('snapshotIncludeCollectionList requires a non-empty tableIncludeList');
  }
  const columnIncludeList = normalizePatternList(options.columnIncludeList, 'columnIncludeList');
  const columnExcludeList = normalizePatternList(options.columnExcludeList, 'columnExcludeList');
  if (columnIncludeList.length && columnExcludeList.length) {
    throw new ConfigurationError('columnIncludeList and columnExcludeList cannot both be set');
  }
  if (options.skipMessagesWithoutChange !== undefined && typeof options.skipMessagesWithoutChange !== 'boolean') {
    throw new ConfigurationError('skipMessagesWithoutChange must be a boolean');
  }
  if (options.readOnly !== undefined && typeof options.readOnly !== 'boolean') {
    throw new ConfigurationError('readOnly must be a boolean');
  }
  if (options.publishViaPartitionRoot !== undefined && typeof options.publishViaPartitionRoot !== 'boolean') {
    throw new ConfigurationError('publishViaPartitionRoot must be a boolean');
  }
  const messagePrefixIncludeList = normalizePatternList(
    options.messagePrefixIncludeList,
    'messagePrefixIncludeList',
  );
  const messagePrefixExcludeList = normalizePatternList(
    options.messagePrefixExcludeList,
    'messagePrefixExcludeList',
  );
  if (messagePrefixIncludeList.length && messagePrefixExcludeList.length) {
    throw new ConfigurationError('messagePrefixIncludeList and messagePrefixExcludeList cannot both be set');
  }
  const signalDataCollections = normalizePostgresSignalDataCollections(options.signalDataCollectionList);
  if (typeof options.topicPrefix !== 'string' || options.topicPrefix.length === 0) {
    throw new ConfigurationError('topicPrefix must be a non-empty string');
  }
  if (options.tombstonesOnDelete !== undefined && typeof options.tombstonesOnDelete !== 'boolean') {
    throw new ConfigurationError('tombstonesOnDelete must be a boolean');
  }
  if (options.provideTransactionMetadata !== undefined && typeof options.provideTransactionMetadata !== 'boolean') {
    throw new ConfigurationError('provideTransactionMetadata must be a boolean');
  }
  if (options.includeSchemaChanges !== undefined && typeof options.includeSchemaChanges !== 'boolean') {
    throw new ConfigurationError('includeSchemaChanges must be a boolean');
  }
  if (options.includeSchemaComments !== undefined && typeof options.includeSchemaComments !== 'boolean') {
    throw new ConfigurationError('includeSchemaComments must be a boolean');
  }
  if (options.slotFailover !== undefined && typeof options.slotFailover !== 'boolean') {
    throw new ConfigurationError('slotFailover must be a boolean');
  }
  const offsetMismatchStrategy = options.offsetMismatchStrategy ?? 'trust_offset';
  if (offsetMismatchStrategy !== 'no_validation' && offsetMismatchStrategy !== 'trust_offset' &&
    offsetMismatchStrategy !== 'trust_slot' && offsetMismatchStrategy !== 'trust_greater_lsn') {
    throw new ConfigurationError(
      'offsetMismatchStrategy must be no_validation, trust_offset, trust_slot, or trust_greater_lsn',
    );
  }
  if (options.dropSlotOnStop !== undefined && typeof options.dropSlotOnStop !== 'boolean') {
    throw new ConfigurationError('dropSlotOnStop must be a boolean');
  }
  if (options.slotStreamParams !== undefined && typeof options.slotStreamParams !== 'string') {
    throw new ConfigurationError('slotStreamParams must be a string');
  }
  if (options.replicaIdentityAutosetValues !== undefined && typeof options.replicaIdentityAutosetValues !== 'string') {
    throw new ConfigurationError('replicaIdentityAutosetValues must be a string');
  }
  const replicaIdentityAutosetValues = options.replicaIdentityAutosetValues === undefined
    ? []
    : parsePostgresReplicaIdentityOverrides(options.replicaIdentityAutosetValues);
  const slotMaxRetries = options.slotMaxRetries ?? 6;
  if (!Number.isSafeInteger(slotMaxRetries) || slotMaxRetries < 0) {
    throw new ConfigurationError('slotMaxRetries must be a non-negative safe integer');
  }
  const slotRetryDelayMs = options.slotRetryDelayMs ?? 10_000;
  const statusUpdateIntervalMs = options.statusUpdateIntervalMs ?? 10_000;
  const streamingBatchSize = options.streamingBatchSize ?? DEFAULT_POSTGRES_STREAMING_BATCH_SIZE;
  const streamingBatchIntervalMs = options.streamingBatchIntervalMs ?? 25;
  const streamingBatchMaxBytes = options.streamingBatchMaxBytes ?? 16 * 1024 * 1024;
  if (!Number.isSafeInteger(streamingBatchSize) || streamingBatchSize < 1 || streamingBatchSize > 10_000) {
    throw new ConfigurationError('streamingBatchSize must be an integer between 1 and 10000');
  }
  if (!Number.isSafeInteger(streamingBatchIntervalMs) || streamingBatchIntervalMs < 1 ||
    streamingBatchIntervalMs > MAX_TIMER_DELAY_MS) {
    throw new ConfigurationError('streamingBatchIntervalMs must be an integer between 1 and 2147483647');
  }
  if (!Number.isSafeInteger(streamingBatchMaxBytes) || streamingBatchMaxBytes < 1) {
    throw new ConfigurationError('streamingBatchMaxBytes must be a positive safe integer');
  }
  const lsnFlushMode = options.lsnFlushMode ??
    (options.flushLsnSource === undefined ? 'connector' : options.flushLsnSource ? 'connector' : 'manual');
  const lsnFlushTimeoutMs = options.lsnFlushTimeoutMs ?? 30_000;
  const lsnFlushTimeoutAction = options.lsnFlushTimeoutAction ?? 'fail';
  if (!Number.isSafeInteger(slotRetryDelayMs) || slotRetryDelayMs < 0 || slotRetryDelayMs > MAX_TIMER_DELAY_MS) {
    throw new ConfigurationError('slotRetryDelayMs must be an integer between 0 and 2147483647');
  }
  if (!Number.isSafeInteger(statusUpdateIntervalMs) || statusUpdateIntervalMs < 1 ||
    statusUpdateIntervalMs > MAX_TIMER_DELAY_MS) {
    throw new ConfigurationError('statusUpdateIntervalMs must be an integer between 1 and 2147483647');
  }
  if (options.flushLsnSource !== undefined && typeof options.flushLsnSource !== 'boolean') {
    throw new ConfigurationError('flushLsnSource must be a boolean');
  }
  if (lsnFlushMode !== 'connector' && lsnFlushMode !== 'manual' && lsnFlushMode !== 'connector_and_driver') {
    throw new ConfigurationError('lsnFlushMode must be connector, manual, or connector_and_driver');
  }
  if (!Number.isSafeInteger(lsnFlushTimeoutMs) || lsnFlushTimeoutMs < 1 ||
    lsnFlushTimeoutMs > MAX_TIMER_DELAY_MS) {
    throw new ConfigurationError('lsnFlushTimeoutMs must be an integer between 1 and 2147483647');
  }
  if (lsnFlushTimeoutAction !== 'fail' && lsnFlushTimeoutAction !== 'warn' && lsnFlushTimeoutAction !== 'ignore') {
    throw new ConfigurationError('lsnFlushTimeoutAction must be fail, warn, or ignore');
  }
  if (options.hstoreHandlingMode !== undefined &&
    options.hstoreHandlingMode !== 'json' && options.hstoreHandlingMode !== 'map' &&
    options.hstoreHandlingMode !== 'raw') {
    throw new ConfigurationError('hstoreHandlingMode must be json, map, or raw');
  }
  if (options.binaryHandlingMode !== undefined &&
    options.binaryHandlingMode !== 'bytes' && options.binaryHandlingMode !== 'base64' &&
    options.binaryHandlingMode !== 'base64-url-safe' && options.binaryHandlingMode !== 'hex') {
    throw new ConfigurationError('binaryHandlingMode must be bytes, base64, base64-url-safe, or hex');
  }
  if (options.pgoutputDataFormat !== undefined &&
    options.pgoutputDataFormat !== 'text' && options.pgoutputDataFormat !== 'binary') {
    throw new ConfigurationError('pgoutputDataFormat must be text or binary');
  }
  if (options.pgoutputOrigin !== undefined &&
    options.pgoutputOrigin !== 'any' && options.pgoutputOrigin !== 'none') {
    throw new ConfigurationError('pgoutputOrigin must be any or none');
  }
  if (options.intervalHandlingMode !== undefined &&
    options.intervalHandlingMode !== 'numeric' && options.intervalHandlingMode !== 'string') {
    throw new ConfigurationError('intervalHandlingMode must be numeric or string');
  }
  if (options.decimalHandlingMode !== undefined && options.decimalHandlingMode !== 'precise' &&
    options.decimalHandlingMode !== 'string' && options.decimalHandlingMode !== 'double') {
    throw new ConfigurationError('decimalHandlingMode must be precise, string, or double');
  }
  if (options.moneyFractionDigits !== undefined &&
    (!Number.isInteger(options.moneyFractionDigits) || options.moneyFractionDigits < 0 ||
      options.moneyFractionDigits > 10)) {
    throw new ConfigurationError('moneyFractionDigits must be an integer between 0 and 10');
  }
  if (options.heartbeatIntervalMs !== undefined &&
    (!Number.isSafeInteger(options.heartbeatIntervalMs) || options.heartbeatIntervalMs < 0 ||
      options.heartbeatIntervalMs > MAX_TIMER_DELAY_MS)) {
    throw new ConfigurationError('heartbeatIntervalMs must be an integer between 0 and 2147483647');
  }
  if (options.snapshotDelayMs !== undefined &&
    (!Number.isSafeInteger(options.snapshotDelayMs) || options.snapshotDelayMs < 0 ||
      options.snapshotDelayMs > MAX_TIMER_DELAY_MS)) {
    throw new ConfigurationError('snapshotDelayMs must be an integer between 0 and 2147483647');
  }
  if (options.heartbeatTopicPrefix !== undefined &&
    (typeof options.heartbeatTopicPrefix !== 'string' || options.heartbeatTopicPrefix.length === 0)) {
    throw new ConfigurationError('heartbeatTopicPrefix must be a non-empty string');
  }
  if (options.unavailableValuePlaceholder !== undefined &&
    (typeof options.unavailableValuePlaceholder !== 'string' || options.unavailableValuePlaceholder.length === 0)) {
    throw new ConfigurationError('unavailableValuePlaceholder must be a non-empty string');
  }
  if (options.unavailableValuePlaceholder?.startsWith('hex:') === true &&
    !/^hex:(?:[0-9a-fA-F]{2})*$/.test(options.unavailableValuePlaceholder)) {
    throw new ConfigurationError('Hex unavailableValuePlaceholder must contain pairs of hexadecimal digits');
  }
  if (options.reconnect !== undefined &&
    (typeof options.reconnect !== 'object' || options.reconnect === null || Array.isArray(options.reconnect))) {
    throw new ConfigurationError('reconnect must be an object');
  }

  const environmentPort = process.env.PGPORT === undefined ? undefined : Number(process.env.PGPORT);
  const port = options.connection.port ?? environmentPort ?? 5432;
  if (!Number.isInteger(port) || port < 1 || port > 65_535) {
    throw new ConfigurationError('PostgreSQL port must be between 1 and 65535');
  }
  const snapshotBatchSize = options.snapshotBatchSize ?? 10_240;
  if (!Number.isInteger(snapshotBatchSize) || snapshotBatchSize < 1 || snapshotBatchSize > 50_000) {
    throw new ConfigurationError('snapshotBatchSize must be an integer between 1 and 50000');
  }
  const incrementalSnapshotChunkSize = options.incrementalSnapshotChunkSize ?? 1024;
  if (!Number.isSafeInteger(incrementalSnapshotChunkSize) || incrementalSnapshotChunkSize < 1 ||
    incrementalSnapshotChunkSize > 50_000) {
    throw new ConfigurationError('incrementalSnapshotChunkSize must be an integer between 1 and 50000');
  }
  const incrementalSnapshotWatermarkingStrategy = options.incrementalSnapshotWatermarkingStrategy ?? 'insert_insert';
  if (incrementalSnapshotWatermarkingStrategy !== 'insert_insert' &&
    incrementalSnapshotWatermarkingStrategy !== 'insert_delete') {
    throw new ConfigurationError('incrementalSnapshotWatermarkingStrategy must be insert_insert or insert_delete');
  }
  const snapshotLockingMode = options.snapshotLockingMode ?? 'none';
  if (snapshotLockingMode !== 'none' && snapshotLockingMode !== 'shared') {
    throw new ConfigurationError('snapshotLockingMode must be none or shared');
  }
  const snapshotLockTimeoutMs = options.snapshotLockTimeoutMs ?? DEFAULT_SNAPSHOT_LOCK_TIMEOUT_MS;
  if (!Number.isSafeInteger(snapshotLockTimeoutMs) || snapshotLockTimeoutMs < 1 ||
    snapshotLockTimeoutMs > MAX_TIMER_DELAY_MS) {
    throw new ConfigurationError('snapshotLockTimeoutMs must be an integer between 1 and 2147483647');
  }
  const maxTransactionEvents = options.maxTransactionEvents ?? null;
  if (maxTransactionEvents !== null && (!Number.isSafeInteger(maxTransactionEvents) || maxTransactionEvents < 1)) {
    throw new ConfigurationError('maxTransactionEvents must be a positive safe integer');
  }
  const maxTransactionBytes = options.maxTransactionBytes ?? null;
  if (maxTransactionBytes !== null && (!Number.isSafeInteger(maxTransactionBytes) || maxTransactionBytes < 1)) {
    throw new ConfigurationError('maxTransactionBytes must be a positive safe integer');
  }
  const snapshotMode = options.snapshotMode ?? 'initial';
  if (snapshotMode !== 'initial' && snapshotMode !== 'initial-only' &&
    snapshotMode !== 'always' && snapshotMode !== 'no-data' && snapshotMode !== 'when-needed' &&
    snapshotMode !== 'configuration_based' && snapshotMode !== 'custom') {
    throw new ConfigurationError('snapshotMode must be initial, initial-only, always, no-data, when-needed, configuration_based, or custom');
  }
  const snapshotIsolationMode = options.snapshotIsolationMode ?? 'repeatable-read';
  if (snapshotIsolationMode !== 'serializable' && snapshotIsolationMode !== 'repeatable-read' &&
    snapshotIsolationMode !== 'read-committed' && snapshotIsolationMode !== 'read-uncommitted') {
    throw new ConfigurationError(
      'snapshotIsolationMode must be serializable, repeatable-read, read-committed, or read-uncommitted',
    );
  }
  const snapshotDelayMs = options.snapshotDelayMs ?? 0;
  const slotFailover = options.slotFailover ?? false;
  const unavailableValuePlaceholder = options.unavailableValuePlaceholder ?? DEFAULT_UNAVAILABLE_VALUE_PLACEHOLDER;
  const hstoreHandlingMode = options.hstoreHandlingMode ?? 'json';
  const binaryHandlingMode = options.binaryHandlingMode ?? 'bytes';
  const pgoutputDataFormat = options.pgoutputDataFormat ?? 'text';
  const pgoutputOrigin = options.pgoutputOrigin ?? 'any';
  const intervalHandlingMode = options.intervalHandlingMode ?? 'numeric';
  const decimalHandlingMode = options.decimalHandlingMode ?? 'precise';
  const moneyFractionDigits = options.moneyFractionDigits ?? 2;
  const heartbeatIntervalMs = options.heartbeatIntervalMs ?? 0;
  const heartbeatActionQuery = options.heartbeatActionQuery ?? null;
  if (heartbeatActionQuery !== null && (typeof heartbeatActionQuery !== 'string' || heartbeatActionQuery.trim().length === 0)) {
    throw new ConfigurationError('heartbeatActionQuery must be a non-empty string');
  }
  const heartbeatTopicPrefix = options.heartbeatTopicPrefix ?? DEFAULT_HEARTBEAT_TOPIC_PREFIX;

  const reconnect = {
    initialDelayMs: options.reconnect?.initialDelayMs ?? 1000,
    maxDelayMs: options.reconnect?.maxDelayMs ?? 30_000,
    maxRetries: options.reconnect?.maxRetries ?? Number.POSITIVE_INFINITY,
  };
  if (!Number.isSafeInteger(reconnect.initialDelayMs) || reconnect.initialDelayMs < 0 ||
    reconnect.initialDelayMs > MAX_TIMER_DELAY_MS ||
    !Number.isSafeInteger(reconnect.maxDelayMs) || reconnect.maxDelayMs < reconnect.initialDelayMs ||
    reconnect.maxDelayMs > MAX_TIMER_DELAY_MS ||
    !(Number.isSafeInteger(reconnect.maxRetries) || reconnect.maxRetries === Number.POSITIVE_INFINITY) ||
    reconnect.maxRetries < 0) {
    throw new ConfigurationError(
      'reconnect delays must be integers between 0 and 2147483647, and maxRetries must be a non-negative safe integer',
    );
  }

  return {
    connection: options.connection,
    slotName: options.slotName,
    publicationName: options.publicationName,
    publicationAutoCreateMode,
    publishViaPartitionRoot: options.publishViaPartitionRoot ?? false,
    topicPrefix: options.topicPrefix,
    topicNamingStrategy: options.topicNamingStrategy ?? new SchemaTopicNamingStrategy({
      topicPrefix: options.topicPrefix,
      topicHeartbeatPrefix: options.heartbeatTopicPrefix ?? DEFAULT_HEARTBEAT_TOPIC_PREFIX,
    }),
    pluginName,
    dropSlotOnStop: options.dropSlotOnStop ?? false,
    slotFailover,
    offsetMismatchStrategy,
    slotStreamParams: options.slotStreamParams ?? '',
    slotMaxRetries,
    slotRetryDelayMs,
    statusUpdateIntervalMs,
    streamingBatchSize,
    streamingBatchIntervalMs,
    streamingBatchMaxBytes,
    lsnFlushMode,
    lsnFlushTimeoutMs,
    lsnFlushTimeoutAction,
    replicaIdentityAutosetValues: options.replicaIdentityAutosetValues ?? '',
    replicaIdentityOverrides: replicaIdentityAutosetValues,
    snapshotMode,
    snapshotter: options.snapshotter ?? createSnapshotterForMode(snapshotMode, options.snapshotterProperties),
    snapshotIsolationMode,
    snapshotDelayMs,
    snapshotSelectStatementOverrides: Object.freeze({ ...snapshotSelectStatementOverrides }),
    schemaIncludeList,
    schemaExcludeList,
    messageKeyColumns,
    skippedOperations: new Set(skippedOperations),
    tableIncludeList,
    tableExcludeList,
    snapshotIncludeCollectionList,
    columnIncludeList,
    columnExcludeList,
    skipMessagesWithoutChange: options.skipMessagesWithoutChange ?? false,
    messagePrefixIncludeList,
    messagePrefixExcludeList,
    signalDataCollections,
    readOnly: options.readOnly ?? false,
    incrementalSnapshotChunkSize,
    incrementalSnapshotWatermarkingStrategy,
    snapshotBatchSize,
    snapshotLockingMode,
    snapshotLockTimeoutMs,
    maxTransactionEvents,
    maxTransactionBytes,
    tombstonesOnDelete: options.tombstonesOnDelete ?? true,
    provideTransactionMetadata: options.provideTransactionMetadata ?? false,
    includeSchemaChanges: options.includeSchemaChanges ?? true,
    includeSchemaComments: options.includeSchemaComments ?? false,
    hstoreHandlingMode,
    binaryHandlingMode,
    pgoutputDataFormat,
    pgoutputOrigin,
    intervalHandlingMode,
    decimalHandlingMode,
    timePrecisionMode,
    moneyFractionDigits,
    heartbeatIntervalMs,
    heartbeatActionQuery,
    heartbeatTopicPrefix,
    unavailableValuePlaceholder,
    reconnect,
    identity: {
      host: connection.host ?? (process.env.PGHOST || 'localhost'),
      port,
      database: connection.database,
      pluginName,
      slotName: options.slotName,
      publicationName: options.publicationName,
      publicationAutoCreateMode,
      publishViaPartitionRoot: options.publishViaPartitionRoot ?? false,
      topicPrefix: options.topicPrefix,
      snapshotMode,
      snapshotIsolationMode,
      ...(schemaIncludeList.length === 0 ? {} : { schemaIncludeList }),
      ...(schemaExcludeList.length === 0 ? {} : { schemaExcludeList }),
      ...(options.messageKeyColumns === undefined ? {} : { messageKeyColumns: options.messageKeyColumns }),
      ...(skippedOperations.length === 0 ? {} : { skippedOperations: [...new Set(skippedOperations)].sort() }),
      tableIncludeList,
      tableExcludeList,
      snapshotIncludeCollectionList,
      columnIncludeList,
      columnExcludeList,
      skipMessagesWithoutChange: options.skipMessagesWithoutChange ?? false,
      messagePrefixIncludeList,
      messagePrefixExcludeList,
      signalDataCollectionList: signalDataCollections.map((collection) => collection.identifier),
      readOnly: options.readOnly ?? false,
      incrementalSnapshotChunkSize,
      incrementalSnapshotWatermarkingStrategy,
      tombstonesOnDelete: options.tombstonesOnDelete ?? true,
      provideTransactionMetadata: options.provideTransactionMetadata ?? false,
      hstoreHandlingMode,
      binaryHandlingMode,
      pgoutputDataFormat,
      pgoutputOrigin,
      intervalHandlingMode,
      decimalHandlingMode,
      moneyFractionDigits,
      heartbeatTopicPrefix,
      unavailableValuePlaceholder,
    },
  };
}

export function parsePostgresReplicaIdentityOverrides(value: string): readonly PostgresReplicaIdentityOverride[] {
  if (value.length === 0) throw new ConfigurationError('replicaIdentityAutosetValues must not be empty');
  const entries = value.split(',');
  while (entries.at(-1) === '') entries.pop();
  return entries.map((entry) => {
    const match = /^\s*(?<pattern>[^\s:]+):(?<identity>DEFAULT|INDEX (?<indexName>.\w*)|FULL|NOTHING)\s*$/i.exec(entry);
    const groups = match?.groups;
    const pattern = groups?.['pattern'];
    const identity = groups?.['identity'];
    if (pattern === undefined || identity === undefined) {
      throw new ConfigurationError(`Invalid replica identity mapping ${entry}`);
    }
    let compiledPattern: RegExp;
    try {
      compiledPattern = compileWholeValueRegex(pattern);
    } catch (error) {
      throw new ConfigurationError(
        `Invalid table pattern in replica identity mapping ${entry}: ${error instanceof Error ? error.message : String(error)}`,
      );
    }
    const mode = identity.replace(/\s.*$/, '').toUpperCase() as PostgresReplicaIdentityMode;
    const indexName = groups?.['indexName'];
    return {
      pattern: compiledPattern,
      mode,
      ...(mode !== 'INDEX' || indexName === undefined ? {} : { indexName }),
    };
  });
}

export function createPgClientConfig(connection: PostgresConnectionOptions): ClientConfig {
  const startupOptions = [process.env.PGOPTIONS, '-c DateStyle=ISO,YMD -c extra_float_digits=1']
    .filter((option): option is string => option !== undefined && option.length > 0)
    .join(' ');
  const config: ClientConfig = {
    database: connection.database,
    port: connection.port ?? Number(process.env.PGPORT ?? 5432),
    application_name: connection.applicationName ?? 'debezium-typescript',
    options: startupOptions,
  };
  if (connection.host !== undefined) Object.assign(config, { host: connection.host });
  if (connection.user !== undefined) Object.assign(config, { user: connection.user });
  if (connection.password !== undefined) Object.assign(config, { password: connection.password });
  if (connection.ssl !== undefined) Object.assign(config, { ssl: connection.ssl });
  Object.assign(config, {
    connectionTimeoutMillis: connection.connectionTimeoutMillis ?? DEFAULT_CONNECTION_TIMEOUT_MS,
  });
  return config;
}

export async function configurePgClientSession(client: Client): Promise<void> {
  await client.query("SET client_encoding TO 'UTF8'");
  await client.query("SET DateStyle TO 'ISO,YMD'");
  await client.query('SET extra_float_digits TO 1');
}

function validateIdentifier(value: unknown, name: string): asserts value is string {
  if (typeof value !== 'string' || value.length === 0 || value.includes('\0') ||
    Buffer.byteLength(value, 'utf8') > 63) {
    throw new ConfigurationError(
      `${name} must be a non-empty PostgreSQL identifier without a zero byte and at most 63 UTF-8 bytes`,
    );
  }
}

function normalizeTableFilter(value: unknown, name: string): readonly string[] {
  return normalizePatternList(value, name);
}

function normalizePatternList(value: unknown, name: string): readonly string[] {
  if (value === undefined) return [];
  if (!Array.isArray(value) ||
    value.some((pattern) => typeof pattern !== 'string' || pattern.length === 0)) {
    throw new ConfigurationError(`${name} must be an array of non-empty regular expressions`);
  }
  const patterns = value as string[];
  for (const pattern of patterns) {
    try {
      compileWholeValueRegex(pattern);
    } catch {
      throw new ConfigurationError(`${name} contains an invalid regular expression: ${pattern}`);
    }
  }
  return [...patterns].sort();
}

function normalizePostgresSignalDataCollections(
  value: readonly string[] | undefined,
): readonly PostgresSignalDataCollection[] {
  if (value === undefined) return Object.freeze([]);
  if (!Array.isArray(value) || value.some((identifier) => typeof identifier !== 'string')) {
    throw new ConfigurationError('signalDataCollectionList must be an array of <schema>.<table> identifiers');
  }
  const collections = value.map((identifier) => {
    const parts = splitQualifiedIdentifier(identifier);
    if (parts.length !== 2 || parts.some((part) => part.length === 0)) {
      throw new ConfigurationError("signal.data.collection entries must use '<schema>.<table>' form");
    }
    const [schema, table] = parts as [string, string];
    validateIdentifier(schema, 'signal.data.collection schema');
    validateIdentifier(table, 'signal.data.collection table');
    return Object.freeze({ schema, table, identifier: formatPostgresTableIdentifier(schema, table) });
  });
  const unique = new Set<string>();
  for (const collection of collections) {
    if (unique.has(collection.identifier)) {
      throw new ConfigurationError(`signal.data.collection contains duplicate table '${collection.identifier}'`);
    }
    unique.add(collection.identifier);
  }
  return Object.freeze(collections);
}

function splitQualifiedIdentifier(value: string): string[] {
  const parts: string[] = [];
  let part = '';
  let quoted = false;
  for (let index = 0; index < value.length; index++) {
    const character = value[index]!;
    if (character === '"') {
      if (quoted && value[index + 1] === '"') {
        part += '"';
        index++;
      } else {
        quoted = !quoted;
      }
    } else if (character === '.' && !quoted) {
      parts.push(part.trim());
      part = '';
    } else {
      part += character;
    }
  }
  if (quoted) throw new ConfigurationError('signal.data.collection contains an unterminated quoted identifier');
  parts.push(part.trim());
  return parts;
}

function formatPostgresTableIdentifier(schema: string, table: string): string {
  const quotePart = (part: string): string => part.includes('.') || part.includes('"')
    ? `"${part.replaceAll('"', '""')}"`
    : part;
  return `${quotePart(schema)}.${quotePart(table)}`;
}

function validateReplicationSlotName(value: unknown): asserts value is string {
  if (typeof value !== 'string' || !/^[a-z0-9_]{1,63}$/.test(value)) {
    throw new ConfigurationError(
      'slotName must contain 1 to 63 lowercase letters, digits, or underscores',
    );
  }
}
