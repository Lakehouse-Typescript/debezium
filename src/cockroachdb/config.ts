import { ConnectDataError } from '../connect/data.js';
import { parseCockroachChangefeedOptions } from './changefeed.js';
import { createSnapshotterForMode, type Snapshotter } from '../connect/snapshotter.js';
import type { ConnectionOptions } from 'node:tls';

export type CockroachChangefeedSinkType = 'kafka' | 'sinkless';
export type CockroachSnapshotMode =
  | 'initial'
  | 'initial_only'
  | 'always'
  | 'no_data'
  | 'never'
  | 'when_needed'
  | 'configuration_based'
  | 'custom';

export interface CockroachDbConnectorOptions {
  readonly connection: CockroachDbConnectionOptions;
  readonly topicPrefix: string;
  readonly snapshotMode?: CockroachSnapshotMode;
  readonly snapshotter?: Snapshotter;
  readonly sinkType?: CockroachChangefeedSinkType;
  readonly sinkUri?: string;
  readonly sinkTopicPrefix?: string;
  readonly kafkaBootstrapServers?: string;
  readonly kafkaGroupId?: string;
  readonly kafkaAutoOffsetReset?: 'earliest' | 'latest';
  readonly kafkaConsumerOffsetCommitEnabled?: boolean;
  readonly maxTablesPerChangefeed?: number;
  readonly sinkOptions?: string;
  readonly kafkaSinkConfig?: string;
  readonly sinkTlsCaCertFile?: string;
  readonly sinkTlsClientCertFile?: string;
  readonly sinkTlsClientKeyFile?: string;
  readonly resolvedInterval?: string;
  readonly initialCursor?: string;
  readonly includeUpdated?: boolean;
  readonly includeDiff?: boolean;
  readonly enrichedProperties?: string;
  readonly tombstonesOnDelete?: boolean;
  readonly tableIncludeList?: readonly string[];
  readonly tableExcludeList?: readonly string[];
  readonly schemaIncludeList?: readonly string[];
  readonly schemaExcludeList?: readonly string[];
  readonly columnIncludeList?: readonly string[];
  readonly columnExcludeList?: readonly string[];
  readonly heartbeatIntervalMs?: number;
  readonly connectionTimeoutMs?: number;
}

export interface CockroachDbConnectionOptions {
  readonly host?: string;
  readonly port?: number;
  readonly database: string;
  readonly user?: string;
  readonly password?: string;
  readonly ssl?: boolean | ConnectionOptions;
}

export interface NormalizedCockroachDbConnectorOptions extends CockroachDbConnectorOptions {
  readonly snapshotMode: CockroachSnapshotMode;
  readonly snapshotter: Snapshotter;
  readonly sinkType: CockroachChangefeedSinkType;
  readonly resolvedInterval: string;
  readonly initialCursor: string;
  readonly includeUpdated: boolean;
  readonly includeDiff: boolean;
  readonly enrichedProperties: string;
  readonly tombstonesOnDelete: boolean;
  readonly heartbeatIntervalMs: number;
  readonly connectionTimeoutMs: number;
  readonly kafkaAutoOffsetReset: 'earliest' | 'latest';
  readonly maxTablesPerChangefeed: number;
  readonly kafkaConsumerOffsetCommitEnabled: boolean;
}

export function normalizeCockroachDbConnectorOptions(
  options: CockroachDbConnectorOptions,
): NormalizedCockroachDbConnectorOptions {
  if (!/^[A-Za-z0-9._-]+$/.test(options.topicPrefix)) {
    throw new ConnectDataError('topic.prefix must contain only letters, numbers, dots, underscores, and hyphens');
  }
  if (options.connection.database.length === 0) throw new ConnectDataError('database.dbname must be a non-empty string');
  const snapshotMode = options.snapshotMode ?? 'initial';
  if (!['initial', 'initial_only', 'always', 'no_data', 'never', 'when_needed', 'configuration_based', 'custom'].includes(snapshotMode)) {
    throw new ConnectDataError(`Unsupported CockroachDB snapshot.mode ${String(snapshotMode)}`);
  }
  const snapshotter = options.snapshotter ?? createSnapshotterForMode(snapshotMode);
  const sinkType = options.sinkType ?? 'kafka';
  if (sinkType !== 'kafka' && sinkType !== 'sinkless') {
    throw new ConnectDataError(`Unsupported CockroachDB changefeed sink type ${String(sinkType)}`);
  }
  if (sinkType === 'kafka' && (options.sinkUri === undefined || options.sinkUri.trim().length === 0)) {
    throw new ConnectDataError('cockroachdb.changefeed.sink.uri is required when the sink type is kafka');
  }
  if (options.sinkUri !== undefined && /[?&](?:topic_name|topic_prefix)=/i.test(options.sinkUri)) {
    throw new ConnectDataError('The changefeed sink URI must not set topic_name or topic_prefix; use the sink topic prefix option');
  }
  const maxTablesPerChangefeed = options.maxTablesPerChangefeed ?? 0;
  if (!Number.isSafeInteger(maxTablesPerChangefeed) || maxTablesPerChangefeed < 0) {
    throw new ConnectDataError('cockroachdb.changefeed.max.tables.per.changefeed must be a non-negative safe integer');
  }
  if (options.kafkaSinkConfig !== undefined && options.kafkaSinkConfig.trim().length > 0) {
    try {
      JSON.parse(options.kafkaSinkConfig);
    } catch (error) {
      throw new ConnectDataError('cockroachdb.changefeed.kafka.sink.config must be valid JSON', { cause: error });
    }
  }
  parseCockroachChangefeedOptions(options.sinkOptions);
  if (options.resolvedInterval !== undefined && !/^\d+(?:ms|s|m|h)$/.test(options.resolvedInterval)) {
    throw new ConnectDataError('cockroachdb.changefeed.resolved.interval must be a duration such as 10s or 1m');
  }
  const heartbeatIntervalMs = options.heartbeatIntervalMs ?? 0;
  if (!Number.isSafeInteger(heartbeatIntervalMs) || heartbeatIntervalMs < 0) {
    throw new ConnectDataError('heartbeat.interval.ms must be a non-negative safe integer');
  }
  const connectionTimeoutMs = options.connectionTimeoutMs ?? 30_000;
  if (!Number.isSafeInteger(connectionTimeoutMs) || connectionTimeoutMs < 1) {
    throw new ConnectDataError('connection.timeout.ms must be a positive safe integer');
  }
  const kafkaAutoOffsetReset = options.kafkaAutoOffsetReset ?? 'earliest';
  if (kafkaAutoOffsetReset !== 'earliest' && kafkaAutoOffsetReset !== 'latest') {
    throw new ConnectDataError('cockroachdb.changefeed.kafka.auto.offset.reset must be earliest or latest');
  }
  const initialCursor = options.initialCursor ?? 'now';
  if (initialCursor.trim().length === 0) throw new ConnectDataError('cockroachdb.changefeed.cursor must be a non-empty string');
  const enrichedProperties = options.enrichedProperties ?? 'source';
  return Object.freeze({
    ...options,
    connection: Object.freeze({ ...options.connection }),
    snapshotMode,
    snapshotter,
    sinkType,
    resolvedInterval: options.resolvedInterval ?? '10s',
    initialCursor: absoluteCursor(initialCursor.trim()),
    includeUpdated: options.includeUpdated ?? false,
    includeDiff: options.includeDiff ?? false,
    tombstonesOnDelete: options.tombstonesOnDelete ?? true,
    enrichedProperties,
    heartbeatIntervalMs,
    connectionTimeoutMs,
    kafkaAutoOffsetReset,
    maxTablesPerChangefeed,
    kafkaConsumerOffsetCommitEnabled: options.kafkaConsumerOffsetCommitEnabled ?? false,
    ...(options.tableIncludeList === undefined ? {} : { tableIncludeList: Object.freeze([...options.tableIncludeList]) }),
    ...(options.tableExcludeList === undefined ? {} : { tableExcludeList: Object.freeze([...options.tableExcludeList]) }),
    ...(options.schemaIncludeList === undefined ? {} : { schemaIncludeList: Object.freeze([...options.schemaIncludeList]) }),
    ...(options.schemaExcludeList === undefined ? {} : { schemaExcludeList: Object.freeze([...options.schemaExcludeList]) }),
    ...(options.columnIncludeList === undefined ? {} : { columnIncludeList: Object.freeze([...options.columnIncludeList]) }),
    ...(options.columnExcludeList === undefined ? {} : { columnExcludeList: Object.freeze([...options.columnExcludeList]) }),
  });
}

const CURSOR_UNIT_NS: Readonly<Record<string, number>> = { ns: 1, us: 1e3, µs: 1e3, ms: 1e6, s: 1e9, m: 60e9, h: 3_600e9, d: 86_400e9 };

/** Fixes a relative cursor such as -1h30m to the time it means now. A reconnect that evaluated it again would skip changes. */
function absoluteCursor(cursor: string): string {
  if (!cursor.startsWith('-')) return cursor;
  if (!/^-(?:\d+(?:\.\d+)?(?:[nuµm]s|[smhd]))+$/.test(cursor)) {
    throw new ConnectDataError(`cockroachdb.changefeed.cursor '${cursor}' is not valid. Write a relative time such as -1h30m`);
  }
  let ago = 0;
  for (const [, amount, unit] of cursor.matchAll(/([\d.]+)([nuµm]s|[smhd])/g)) ago += Number(amount) * CURSOR_UNIT_NS[unit!]!;
  return `${BigInt(Date.now()) * 1_000_000n - BigInt(Math.round(ago))}.0000000000`;
}
