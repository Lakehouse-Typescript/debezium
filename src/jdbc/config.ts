import { ConfigDefinition, ConfigValidators, type ConfigValue } from '../config/configuration.js';
import { ConfigurationError } from '../core/errors.js';
import { isTimeZone } from './values.js';

export type JdbcInsertMode = 'insert' | 'upsert' | 'update';
export type JdbcSchemaEvolution = 'none' | 'basic';
export type JdbcPrimaryKeyMode = 'none' | 'kafka' | 'record_key' | 'record_value' | 'record_header';

export interface JdbcFieldSelector {
  readonly topic: string | null;
  readonly field: string;
}

export interface NormalizedJdbcSinkOptions {
  readonly connectionUrl: string;
  readonly username: string | undefined;
  readonly password: string | undefined;
  readonly insertMode: JdbcInsertMode;
  readonly deleteEnabled: boolean;
  readonly truncateEnabled: boolean;
  readonly primaryKeyMode: JdbcPrimaryKeyMode;
  readonly primaryKeyFields: readonly string[];
  readonly fieldIncludeList: readonly JdbcFieldSelector[];
  readonly fieldExcludeList: readonly JdbcFieldSelector[];
  readonly quoteIdentifiers: boolean;
  readonly collectionNameFormat: string;
  readonly collectionTableFormat: string;
  readonly batchSize: number;
  readonly schemaEvolution: JdbcSchemaEvolution;
  readonly timeZone: string;
  readonly flushMaxRetries: number;
  readonly flushRetryDelayMs: number;
}

export const jdbcSinkConfigDefinition = new ConfigDefinition([
  {
    name: 'connection.url',
    type: 'string',
    required: true,
    importance: 'high',
    documentation: 'Target database URL. Use a driver URL such as postgresql://, mysql://, or mariadb://.',
    validator: ConfigValidators.nonEmptyString,
  },
  { name: 'connection.username', type: 'string', importance: 'high', documentation: 'Target database user.' },
  { name: 'connection.password', type: 'password', importance: 'high', sensitive: true, documentation: 'Target database password.' },
  {
    name: 'insert.mode', type: 'string', defaultValue: 'insert', importance: 'medium',
    allowedValues: ['insert', 'upsert', 'update'], documentation: 'Write create and update events using insert, upsert, or update SQL.',
  },
  {
    name: 'delete.enabled', type: 'boolean', defaultValue: false, importance: 'medium',
    documentation: 'Apply delete events and tombstones to the target table.',
  },
  {
    name: 'truncate.enabled', type: 'boolean', defaultValue: false, importance: 'low',
    documentation: 'Apply Debezium truncate events to the target table.',
  },
  {
    name: 'primary.key.mode', type: 'string', defaultValue: 'none', importance: 'high',
    allowedValues: ['none', 'kafka', 'record_key', 'record_value', 'record_header'],
    documentation: 'Select target key columns from Kafka coordinates, the record key, value, or headers.',
  },
  { name: 'primary.key.fields', type: 'string', defaultValue: '', importance: 'low', documentation: 'Comma-separated target key fields.' },
  { name: 'field.include.list', type: 'string', defaultValue: '', importance: 'low', documentation: 'Comma-separated field names or topic:field selectors to include in target writes.' },
  { name: 'field.exclude.list', type: 'string', defaultValue: '', importance: 'low', documentation: 'Comma-separated field names or topic:field selectors to exclude from target writes.' },
  { name: 'quote.identifiers', type: 'boolean', defaultValue: false, importance: 'low', documentation: 'Quote target table and column identifiers.' },
  {
    name: 'collection.name.format', type: 'string', defaultValue: '${topic}', importance: 'medium',
    documentation: 'Target collection name pattern. Replaces dots in ${topic} with underscores and supports ${source.field} values from Debezium envelopes.',
  },
  {
    name: 'collection.table.format', type: 'string', defaultValue: '${table}', importance: 'medium',
    documentation: 'Target table name pattern. Supports ${topic}, ${schema}, and ${table}.',
  },
  { name: 'batch.size', type: 'int', defaultValue: 500, importance: 'low', documentation: 'Maximum records processed in one sink batch.' },
  {
    name: 'schema.evolution', type: 'string', defaultValue: 'none', importance: 'medium', allowedValues: ['none', 'basic'],
    documentation: 'With basic, create missing target tables and add missing columns. Supported for PostgreSQL and MySQL targets.',
  },
  {
    name: 'use.time.zone', type: 'string', defaultValue: 'UTC', importance: 'medium',
    documentation: 'Time zone used when a zoned value is written to a column without a time zone.',
    validator: (value) => typeof value === 'string' && isTimeZone(value) ? undefined : 'Must be a valid time zone',
  },
  {
    name: 'flush.max.retries', type: 'int', defaultValue: 5, importance: 'low', validator: ConfigValidators.range({ min: 0 }),
    documentation: 'Maximum retries after a transient database error such as a deadlock or a lost connection.',
  },
  {
    name: 'flush.retry.delay.ms', type: 'int', defaultValue: 1000, importance: 'low', validator: ConfigValidators.range({ min: 0 }),
    documentation: 'Milliseconds to wait before each retry.',
  },
], { componentName: 'JDBC sink connector' });

export function normalizeJdbcSinkOptions(input: Readonly<Record<string, string>>): NormalizedJdbcSinkOptions {
  const parsed = jdbcSinkConfigDefinition.parse(input);
  const connectionUrl = parsed.getString('connection.url');
  if (connectionUrl === undefined) throw new ConfigurationError('connection.url is required');
  const insertMode = parsed.getString('insert.mode') ?? 'insert';
  const primaryKeyMode = parsed.getString('primary.key.mode') ?? 'none';
  if (!isInsertMode(insertMode)) throw new ConfigurationError('insert.mode must be insert, upsert, or update');
  if (!isPrimaryKeyMode(primaryKeyMode)) {
    throw new ConfigurationError('primary.key.mode must be none, kafka, record_key, record_value, or record_header');
  }
  const deleteEnabled = parsed.getBoolean('delete.enabled') ?? false;
  if (deleteEnabled && !['record_key', 'record_value', 'record_header'].includes(primaryKeyMode)) {
    throw new ConfigurationError('delete.enabled requires primary.key.mode to be record_key, record_value, or record_header');
  }
  if (insertMode !== 'insert' && primaryKeyMode === 'none') {
    throw new ConfigurationError(`${insertMode} mode requires a primary key`);
  }
  const batchSize = parsed.getInt('batch.size') ?? 500;
  if (batchSize < 1) throw new ConfigurationError('batch.size must be a positive integer');
  const password = parsed.getPassword('connection.password')?.value;
  const fields = (parsed.getString('primary.key.fields') ?? '').split(',').map((field) => field.trim()).filter(Boolean);
  const fieldIncludeList = parseFieldSelectors(parsed.getString('field.include.list') ?? '', 'field.include.list');
  const fieldExcludeList = parseFieldSelectors(parsed.getString('field.exclude.list') ?? '', 'field.exclude.list');
  if (fieldIncludeList.length > 0 && fieldExcludeList.length > 0) {
    throw new ConfigurationError('field.include.list and field.exclude.list cannot both be configured');
  }
  return Object.freeze({
    connectionUrl,
    username: parsed.getString('connection.username'),
    password,
    insertMode,
    deleteEnabled,
    truncateEnabled: parsed.getBoolean('truncate.enabled') ?? false,
    primaryKeyMode,
    primaryKeyFields: Object.freeze([...new Set(fields)]),
    fieldIncludeList,
    fieldExcludeList,
    quoteIdentifiers: parsed.getBoolean('quote.identifiers') ?? false,
    collectionNameFormat: parsed.getString('collection.name.format') ?? '${topic}',
    collectionTableFormat: parsed.getString('collection.table.format') ?? '${table}',
    batchSize,
    schemaEvolution: parsed.getString('schema.evolution') === 'basic' ? 'basic' : 'none',
    timeZone: parsed.getString('use.time.zone') ?? 'UTC',
    flushMaxRetries: parsed.getInt('flush.max.retries') ?? 5,
    flushRetryDelayMs: parsed.getInt('flush.retry.delay.ms') ?? 1000,
  });
}

function parseFieldSelectors(value: string, name: string): readonly JdbcFieldSelector[] {
  const parts = value.length === 0 ? [] : value.split(',').map((part) => part.trim());
  if (parts.some((part) => part.length === 0)) {
    throw new ConfigurationError(`${name} cannot contain empty selectors`);
  }
  const selectors = parts.map((part): JdbcFieldSelector => {
    const separator = part.indexOf(':');
    if (separator < 0) return Object.freeze({ topic: null, field: part });
    if (separator === 0 || separator === part.length - 1 || separator !== part.lastIndexOf(':')) {
      throw new ConfigurationError(`${name} entries must be field names or topic:field selectors`);
    }
    const topic = part.slice(0, separator).trim();
    const field = part.slice(separator + 1).trim();
    if (topic.length === 0 || field.length === 0) {
      throw new ConfigurationError(`${name} entries must be field names or topic:field selectors`);
    }
    return Object.freeze({ topic, field });
  });
  return Object.freeze(selectors);
}

function isInsertMode(value: ConfigValue | undefined): value is JdbcInsertMode {
  return value === 'insert' || value === 'upsert' || value === 'update';
}

function isPrimaryKeyMode(value: ConfigValue | undefined): value is JdbcPrimaryKeyMode {
  return value === 'none' || value === 'kafka' || value === 'record_key' || value === 'record_value' || value === 'record_header';
}
