import { ConfigurationError } from '../core/errors.js';
import { compileWholeValueRegex } from '../core/regex.js';
import { SchemaTopicNamingStrategy, type TopicNamingStrategy } from '../relational/topic-naming-strategy.js';

export type SqliteSnapshotMode = 'initial' | 'initial_only' | 'always' | 'no_data';
export type SqliteSchemaChangeMode = 'fail' | 'snapshot';
export type SqliteEventConvertingFailureHandlingMode = 'fail' | 'warn' | 'skip';

export interface SqliteConnectorOptions {
  readonly databaseFilePath: string;
  readonly topicPrefix: string;
  /** Distinguishes independent captures that publish to the same topic prefix. */
  readonly captureId?: string;
  /** Adopt the old shared log when resuming an existing checkpoint. */
  readonly adoptLegacyLog?: boolean;
  readonly topicNamingStrategy?: TopicNamingStrategy;
  readonly snapshotMode?: SqliteSnapshotMode;
  /** Snapshot affected tables when their capture schema changes. */
  readonly schemaChangeMode?: SqliteSchemaChangeMode;
  readonly cdcLogBatchSize?: number;
  readonly logCompactionThreshold?: number;
  readonly pollIntervalMs?: number;
  readonly tableIncludeList?: readonly string[];
  readonly tableExcludeList?: readonly string[];
  readonly columnIncludeList?: readonly string[];
  readonly columnExcludeList?: readonly string[];
  readonly tombstonesOnDelete?: boolean;
  readonly eventConvertingFailureHandlingMode?: SqliteEventConvertingFailureHandlingMode;
  readonly nonnullAffinityMismatchFallback?: boolean;
  readonly onWarning?: (message: string) => void;
}

export interface NormalizedSqliteConnectorOptions {
  readonly databaseFilePath: string;
  readonly topicPrefix: string;
  readonly captureId: string | null;
  readonly adoptLegacyLog: boolean;
  readonly topicNamingStrategy: TopicNamingStrategy;
  readonly snapshotMode: SqliteSnapshotMode;
  readonly schemaChangeMode: SqliteSchemaChangeMode;
  readonly cdcLogBatchSize: number;
  readonly logCompactionThreshold: number;
  readonly pollIntervalMs: number;
  readonly tableInclude: readonly RegExp[] | null;
  readonly tableExclude: readonly RegExp[] | null;
  readonly columnInclude: readonly RegExp[] | null;
  readonly columnExclude: readonly RegExp[] | null;
  readonly tombstonesOnDelete: boolean;
  readonly eventConvertingFailureHandlingMode: SqliteEventConvertingFailureHandlingMode;
  readonly nonnullAffinityMismatchFallback: boolean;
  readonly onWarning: ((message: string) => void) | undefined;
}

export function normalizeSqliteOptions(options: SqliteConnectorOptions): NormalizedSqliteConnectorOptions {
  if (typeof options !== 'object' || options === null || Array.isArray(options)) {
    throw new ConfigurationError('SQLite connector options must be an object');
  }
  if (typeof options.databaseFilePath !== 'string' || options.databaseFilePath.trim().length === 0) {
    throw new ConfigurationError('databaseFilePath must be a non-empty string');
  }
  if (typeof options.topicPrefix !== 'string' || options.topicPrefix.trim().length === 0) {
    throw new ConfigurationError('topicPrefix must be a non-empty string');
  }
  if (options.captureId !== undefined && (typeof options.captureId !== 'string' || !options.captureId.trim())) {
    throw new ConfigurationError('captureId must be a non-empty string');
  }
  if (options.adoptLegacyLog !== undefined && typeof options.adoptLegacyLog !== 'boolean') {
    throw new ConfigurationError('adoptLegacyLog must be a boolean');
  }
  if (options.tableIncludeList !== undefined && options.tableExcludeList !== undefined) {
    throw new ConfigurationError('tableIncludeList and tableExcludeList cannot both be set');
  }
  if (options.columnIncludeList !== undefined && options.columnExcludeList !== undefined) {
    throw new ConfigurationError('columnIncludeList and columnExcludeList cannot both be set');
  }
  const snapshotMode = options.snapshotMode ?? 'initial';
  if (snapshotMode !== 'initial' && snapshotMode !== 'initial_only' &&
    snapshotMode !== 'always' && snapshotMode !== 'no_data') {
    throw new ConfigurationError('snapshotMode must be initial, initial_only, always, or no_data');
  }
  const schemaChangeMode = options.schemaChangeMode ?? 'snapshot';
  if (schemaChangeMode !== 'fail' && schemaChangeMode !== 'snapshot') {
    throw new ConfigurationError('schemaChangeMode must be fail or snapshot');
  }
  const cdcLogBatchSize = options.cdcLogBatchSize ?? 1000;
  if (!Number.isSafeInteger(cdcLogBatchSize) || cdcLogBatchSize < 1) {
    throw new ConfigurationError('cdcLogBatchSize must be a positive safe integer');
  }
  const logCompactionThreshold = options.logCompactionThreshold ?? 10_000;
  if (!Number.isSafeInteger(logCompactionThreshold) || logCompactionThreshold < 1) {
    throw new ConfigurationError('logCompactionThreshold must be a positive safe integer');
  }
  const pollIntervalMs = options.pollIntervalMs ?? 1000;
  if (!Number.isSafeInteger(pollIntervalMs) || pollIntervalMs < 0 || pollIntervalMs > 2_147_483_647) {
    throw new ConfigurationError('pollIntervalMs must be an integer between 0 and 2147483647');
  }
  const eventConvertingFailureHandlingMode = options.eventConvertingFailureHandlingMode ?? 'warn';
  if (eventConvertingFailureHandlingMode !== 'fail' && eventConvertingFailureHandlingMode !== 'warn' &&
    eventConvertingFailureHandlingMode !== 'skip') {
    throw new ConfigurationError('eventConvertingFailureHandlingMode must be fail, warn, or skip');
  }
  if (options.tombstonesOnDelete !== undefined && typeof options.tombstonesOnDelete !== 'boolean') {
    throw new ConfigurationError('tombstonesOnDelete must be a boolean');
  }
  if (options.nonnullAffinityMismatchFallback !== undefined &&
    typeof options.nonnullAffinityMismatchFallback !== 'boolean') {
    throw new ConfigurationError('nonnullAffinityMismatchFallback must be a boolean');
  }
  return Object.freeze({
    databaseFilePath: options.databaseFilePath,
    topicPrefix: options.topicPrefix,
    captureId: options.captureId ?? null,
    adoptLegacyLog: options.adoptLegacyLog ?? false,
    topicNamingStrategy: options.topicNamingStrategy ?? new SchemaTopicNamingStrategy({ topicPrefix: options.topicPrefix }),
    snapshotMode,
    schemaChangeMode,
    cdcLogBatchSize,
    logCompactionThreshold,
    pollIntervalMs,
    tableInclude: compilePatterns(options.tableIncludeList, 'tableIncludeList'),
    tableExclude: compilePatterns(options.tableExcludeList, 'tableExcludeList'),
    columnInclude: compilePatterns(options.columnIncludeList, 'columnIncludeList'),
    columnExclude: compilePatterns(options.columnExcludeList, 'columnExcludeList'),
    tombstonesOnDelete: options.tombstonesOnDelete ?? true,
    eventConvertingFailureHandlingMode,
    nonnullAffinityMismatchFallback: options.nonnullAffinityMismatchFallback ?? false,
    onWarning: options.onWarning,
  });
}

function compilePatterns(values: readonly string[] | undefined, name: string): readonly RegExp[] | null {
  if (values === undefined) return null;
  if (!Array.isArray(values) || values.some((value) => typeof value !== 'string' || value.length === 0)) {
    throw new ConfigurationError(name + ' must contain non-empty regular expressions');
  }
  try {
    return Object.freeze(values.map((value) => compileWholeValueRegex(value)));
  } catch (error) {
    throw new ConfigurationError(name + ' contains an invalid regular expression', { cause: error });
  }
}
